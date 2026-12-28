---
id: 25
slug: make-consumer-destruction-safe-during-record-polls
title: "Make consumer destruction safe during record polls"
kind: exec-plan
created_at: 2026-12-27T23:05:07Z
intention: "intention_01mawvzt3menesw31v03kbe2x0"
provenance:
  created_by:
    model: "gpt-6.3-astra"
    harness: "codex-cli"
    at: 2026-12-27T23:05:07Z
  reviews:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T05:39:24Z
      verdict: "changes-requested"
      note: "A null native poll can be an error, the race lacks a reliable drain and release witness, and the released scenario does not enforce poll ordering."
  revisions:
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T05:39:24Z
      mode: "update"
      note: "Preserve native errors and timeout semantics, specify observed drain and cancellation tests, and verify released cohort identity and ordered returns."
    - model: "gpt-6.3-astra"
      harness: "codex-cli"
      at: 2026-12-28T06:00:23Z
      mode: "implement"
      note: "Drain record polls before native release and verify shutdown, cancellation and timeout behavior."
---

# Make consumer destruction safe during record polls

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see [the friction guide](../../agents/skills/exec-plan/FRICTION.md)).


## Purpose / Big Picture

A service should be able to call `destroyConsumer` while its worker waits for Kafka, without first waking or joining the worker. [IR-5](../improvement-requests/5-make-destroying-a-consumer-safe-while-another-thread-polls-it.md) observed a five-second poll outliving a client destroyed after half a second. End idle polls promptly, let every admitted poll finish using native resources before freeing them, and give later polls a predictable result without touching the client.

## Progress

- [x] 2026-12-28 UTC — The pre-fix child control caught release during a held read in both modes. With the fix, all 110 tests selected by `/destroy/` passed, including the two 30-second plain polls. Both returned the state error before destroy returned, with no native overlap and shutdown within one second. Separate sync and async error probes preserved interruption and attributed timeout frames.
- [x] 2026-12-28 UTC — AC-1 through AC-4 passed locally in both modes. All 145 tests selected by `/destroy/` passed, including 47 in the broker destroy group. Normal, instrumented and extracted-package suites each passed 78 unit and 793 integration tests.
- [ ] AC-5 is on hold at the user's request on 2026-12-28 UTC. A future authorized release still needs the published archive, matching tag and both released runs before IR-5 can close.

## Surprises & Discoveries

On 2026-12-27, review found that a null single-message pointer can mean interruption as well as timeout. In `mori://confluentinc/librdkafka`, project-relative `src/rdkafka.c` (source artifact URI pending), `rd_kafka_consume0` sets `EINTR` on callback yield and `ETIMEDOUT` on an empty wait. The existing converter reads the native error number. Blindly retrying nulls would hide errors.

The existing release check accepts a late poll. The async run in `mori://shinzui/rdkafka-hs-kenshou`, project-relative `runs/destroy-during-poll.ItpRjS/01a2b1a3-1702-7455-b163-fcb05d7396d3/run-result.json` (run artifact URI pending), passed on version 1.1.0.0 with `pollReturned=true`, `pollMillis=5010`, `destroyMillis=35` and no failure labels. The worker collects the answer after joining the destroyers, so these fields alone cannot establish the order.

## Decision Log

On 2026-12-27, we chose a per-consumer count and waits of at most 50 ms inside a longer poll. A single wake-up can miss a thread that has entered Haskell but has yet to block in C. Short waits also cover more than one waiting thread. Use the existing `KafkaResponseError RdKafkaRespErrState` for an idle poll ended by destruction or one refused entry. This distinguishes shutdown from an ordinary timeout.

Keep the healthy synchronous batch restriction. A synchronous batch request already returns immediately. Test that result on an open consumer and the shutdown result once destruction starts. Adding synchronous batch consumption would change a separate API contract.

On 2026-12-27, define the start of shutdown as the atomic change that closes admission under the lifecycle lock. A poll racing that change either joins the drain or is refused. Define the end of protected use as leaving the poll scope after all native cleanup. A thread may be descheduled between leaving that scope and reporting its answer. Check resource safety at the release boundaries and separately require the caller-observed order in the idle races. Do not promise scheduling of user code after a poll returns.

On 2026-12-28 UTC the user chose local validation and asked to keep IR-5 open. Leave the package version and both cohort pins unchanged. Test the new worker with a scratch cohort built from the local source distribution. Keep published-client acceptance separate because the local package shares a version number with the existing Hackage release.

## Outcomes & Retrospective

### Local implementation

Destruction closes admission before waiting for the last poll to finish. An interrupted destroyer can retry without losing the drain signal. The five blocking paths share the same bounded waits. A nonempty batch can return earlier than before. A native error or acquired record retains priority over shutdown.

The controlled pre-fix run detected both premature queue release in async mode and premature client destruction in sync mode. The fixed tests observe native reads and outstanding messages at release independently of the caller timestamps. The idle races use one and four destroyers. The late-call probes make 10,000 calls per API and mode after destruction, including separate invalid-size checks. There was no separate `batch-ready` group in this checkout.

### Local validation

On 2026-12-28 UTC the tested source was `59a725d5a6fcdb11c63ed9fca39f48a8542b5a4d` on Apple Silicon Darwin with GHC 9.12.4, librdkafka 2.15.0 and project-local Redpanda v26.2.1. The focused message and fatal runs passed 91 and six tests respectively. Before extending the indefinite cancellation probe to a third read, the unchanged message ownership control passed and all four targeted mutations failed as expected.

The tested local archive retained version 1.1.0.1 and had SHA-256 `81c4ac16b227b443974396b8407ac58e219093191fa40362626561faa6c1b371`. All four components built under the extracted project. A scratch checkout of `mori://shinzui/kafka-effectful` at `75b5676c58eee3f333d3438aac1fbef53672a6a6` used that extraction in all five dependency declarations. Its example build and all 44 tests passed. Cabal package and binding checks passed. Haddock generated the API documentation with ambiguous-name and missing-link warnings.

After refreshing the matrix, all 164 files in the repacked archive matched the checkout. Only `docs/testing/coverage-matrix.json` differed from the tested archive. The repack SHA-256 was `2ecc8bef5f2e07adb4d5cd6fe274a65ff0c74eddb740cbdc6aa9c79f3fed53ee`.

### Coverage review

The measured fingerprint was `57d85f160c654bf5bbcb9e2181f8ac03d7c115145a4a8f07bae80cc1f58ff8c8`. The four nonthreaded runtime cases and 43 tooling tests passed. We rechecked shifted source classifications and removed the obsolete selector exclusions. Waiting for the third native read exercised the indefinite retry argument in all five paths. The two new exclusions cover only the impossible false result of `otherwise` and the lazy unit payload in the drain signal. The signal operation and waiting destroyer both ran. No handwritten miss was unexplained.

The default `python3 scripts/check-coverage.py --allow-open` exited 1. The primary manifest omits 26 supplemental tests. All 17 authentication and nine broker cases passed on isolated Apache Kafka 4.4.0 with Java 21.0.11. Both unknown topic configuration policies passed on their respective brokers. With `--evidence dist-compatibility/plan25-final/combined.json`, both the development and strict checks exited 1 solely for stale `ENV-linux`, `ENV-newer` and `ENV-producer-native-headers` evidence. We refreshed 178 rows and retained the previous fingerprints on those three pending expanded checks.

### Local verification worker

Commit `6d997732e3e930ba565f3854ca415049286b87e8` in `mori://shinzui/rdkafka-hs-kenshou` checks caller order in the scenario and shell verdicts for clients after the two historical pins. Both pinned builds passed 230 examples each and the released payload check passed. The scratch `local25` cohort resolved the unpacked library as a local source. Its unchanged version selected the historical verdict, so we separately checked the full ordering predicate against the saved results with the local cohort identity.

Both assigned consumers had a pending five-second poll when the destroyers started. In both modes the poll started at event 1, destroyers entered at events 2 through 5 and the poll returned `KafkaResponseError RdKafkaRespErrState` at event 6. All four destroyers succeeded. The table retains caller order. The files are local copies under `dist-compatibility/plan25-final/` in this checkout.

| Result | Poll duration | Slowest destroy | Destroy returns |
| --- | ---: | ---: | --- |
| `async-result.json` | 502 ms | 24 ms | 7, 8, 10, 9 |
| `sync-result.json` | 554 ms | 53 ms | 7, 8, 9, 10 |

The eleven-second delay produced only `destroy-slow` at 11,037 ms in `delay-result.json`. For both modes the shell check accepted the ordered result with a synthetic future version and rejected missing, late, duplicate and reversed events, a wrong answer and an already-completed poll. Published package identity and AC-5 remain unverified.

## Context and Orientation

In `src/Kafka/Consumer.hs`, `pollMessage` and `pollMessageAttributed` use the client's own queue in synchronous mode (the application serves callbacks) and a separate message queue in asynchronous mode (a background thread serves callbacks). Async `pollMessageBatch` also takes the callback lock. `withForeignPtr` keeps a Haskell pointer reachable during use, but `finalizeForeignPtr` explicitly frees its resource even if another thread still holds a reference.

`KafkaConf` in `src/Kafka/Internal/Setup.hs` has an `MVar`, a synchronized cell used as a lock, for lifecycle operations. `destroyConsumer` holds it across stopping callback polling, clearing copied messages, releasing the queue and finalizing the client. Application polls do not participate. Holding that lock for an entire poll would make destruction wait for the caller's timeout.

[ADR-1](../adr/consumer-queue-and-teardown-ownership.md) requires one synchronous destruction, repeatable cleanup, and a separate graceful close. [ADR-15](../adr/native-clients-own-persistent-haskell-callback-bridges.md) keeps callbacks alive through shutdown. [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) scopes copying and release of every native message. [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) preserves copied records in arrival order. [ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) gives raised fatal errors priority on a live client. [ADR-22](../adr/async-consumers-require-a-threaded-runtime.md) requires the threaded runtime for async consumers and retains sync batch rejection. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) confines broker tests to private fixtures. [ADR-2](../adr/release-validation-before-publication.md) requires a verified published tag before completion.

[ADR-10](../adr/release-coverage-requires-behavior-and-ownership-evidence.md) calls for observed concurrency boundaries and evidence tied to the tested source. [ADR-27](../adr/release-validation-has-explicit-primary-and-expanded-scopes.md) separates primary validation from broader compatibility work. [ExecPlan 26](26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls.md) has already implemented [IR-6](../improvement-requests/6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md). The code-only fatal query and its test wrapper exist in this tree.

## Plan of Work

### Milestone 1 — Admit polls and drain them before release

Prove the race first with `pollMessage` in each mode. Add cases to the `destroy` group in `test-integration/Kafka/Integration/DestroyTest.hs`. Reuse `runChildProbe` in `test-integration/Kafka/CallbackTestSupport.hs` for a fresh process per case, a 15-second parent deadline and separate coverage output. Add a matching `--destroy-poll-probe` dispatch in `test-integration/Main.hs`. In the child resolve `RDKAFKA_TEST_BROKER` with `resolveBrokers`, then use `newTestEnv`, `withTopic` and `makeGroupId` in `test-integration/Kafka/TestEnv.hs`. Create a one-partition empty topic, disable auto-commit and partition EOF events, call `newAssignedConsumer` and check `assign` to partition zero at the beginning succeeds.

Extend the integration executable's existing C wrappers. These functions intercept calls only in tests, then forward to the real library. In `test-integration/cbits/message_ownership.c` count entry and exit around real calls, saving and restoring the returned `errno` across bookkeeping. Use a separate observation mode that leaves waits and batch capacity unchanged. Expose counters and bounded waits via `test-integration/Kafka/MessageTestSupport.hs`. In sync mode watch `rd_kafka_consumer_poll`. In async mode watch `rd_kafka_consume_queue` or `rd_kafka_consume_batch_queue`. The async background loop also calls `rd_kafka_consumer_poll` from Haskell, so `APPLICATION_CALL` alone cannot identify the worker. Run observed workers in `runInBoundThread` and register their native thread IDs for the duration of the call or polling loop. Unregister in cleanup. Confirm each live path increments its expected counters before relying on zero counts.

Capture just the target consumer at `rd_kafka_new` and its async message queue at creation. Reuse `rdkafka_hs_callbacks_queue_destroying` and `rd_kafka_destroy_flags` in `test-integration/cbits/callback_lifetime.c`. The existing queue wrapper in `test-integration/cbits/admin_ownership.c` already calls the former. At both boundaries record any active native reads and outstanding messages, tracking each acquired message through the return of its real destroy call. Expect one queue release in async mode, none in sync mode, and exactly one client destruction after any queue release. Retire captured handles at release. Never hold an observer mutex across the real call.

For a safe failing control on the old code, hold the worker at native entry on a short empty read and start destruction after observing that barrier. Trap the first attempted release before calling the real destructor, including queue release in async mode. Record the violation, let the worker finish while the resources are still live, then allow cleanup. Require the observer to detect that overlap. Run the fixed timing tests without pausing either thread.

Add a shared poll state to `KafkaConf` in `newKafkaConf`. Update positional matches in `src/Kafka/Internal/Setup.hs`, `src/Kafka/Consumer.hs`, `src/Kafka/Consumer/Callbacks.hs`, `src/Kafka/Producer.hs` and any others found by the build. Use an `IORef` (a mutable cell) holding a record with strict stopping flag and active count fields, plus one initially empty `MVar ()` signalled when the last active poll exits during shutdown. Change flag and count together with `atomicModifyIORef'`. Use `mask` to defer cancellation while changing ownership. Reject a stopped poll without incrementing. Otherwise install `finally` around the restored poll action while still masked. Decrement exactly once even on cancellation. Use `tryPutMVar` to signal without blocking. Keep the state free of native pointers.

Admit each poll before `withForeignPtr`, `pollFatalError`, queue lookup and buffered delivery. Leave the scope only after all copying, native cleanup and result construction. In the existing serialized destroy path atomically close admission first. If the returned count is positive, wait with `readMVar` for drain, meaning every admitted poll has left its scope. A zero count needs no signal. Hold neither the callback lock nor a lock needed by poll exit during this wait. Poll exit must never take the lifecycle lock. After drain, disable callback polling, clear pending messages, release the queue and finalize as today. Publish `ClientDestroyed` last. Keep the stopping flag set even if a waiting destroyer is cancelled and the lifecycle cell is restored. A later destroyer can finish without reopening admission or losing the signal.

For positive timeouts in `src/Kafka/Consumer.hs`, compute one deadline using `GHC.Clock.getMonotonicTimeNSec` and integer arithmetic wide enough for `Timeout` (an `Int` in `src/Kafka/Types.hs`). Before each read check the stop flag, then request at most 50 ms and at most the remaining time rounded up to milliseconds. Make one nonblocking attempt for zero. For `Timeout (-1)` keep repeating finite waits without a deadline. After an empty read check shutdown first, then the deadline. Never restart the caller's timeout. Keep short waits to one call when it consumes the requested interval.

Inside `withPolledMessage` in `src/Kafka/Consumer/Convert.hs`, distinguish null from non-null before discarding pointer information. Decode the null result immediately with the existing error conversion, before reading the clock or running another native call. Only a null result decoded as `RdKafkaRespErrTimedOut` is an empty slice. Return every other error and every non-null result, even an error frame with that same code. Preserve attribution until the plain API drops it. Retry outside the message bracket so each slice has completed cleanup. Add controls for a null non-timeout error and an actual message carrying a timeout code with origin.

For both idle races, start the 30,000 ms call, observe its first native entry and start destruction 500 ms after poll start with the answer still pending. Use one atomic sequence counter to record poll start, destroy entry and both returns as the first actions at those boundaries. Record monotonic times there too. Require the shutdown result in Interfaces and Dependencies, poll return before destroy return, no outstanding native use at release and at most one second from destroy entry to return. Fail on missing events, exceptions, a crash or a child timeout. Run the focused destroy group below before extending the change.

### Milestone 2 — Extend the contract and test its boundaries

Apply the same scope once per public call to `pollMessageAttributed` and `pollMessageBatch`. Share a private attributed read with the plain API to avoid nested admission. Keep the live code-only fatal check before pending delivery, mode checks and batch validation. Preserve `servePendingCallbacks` and `nextPendingMessage` in order. Keep the background loop and explicit `pollConsumerEvents` outside application admission.

For a valid positive-size async batch keep the initial zero-time callback poll. Under `whileNoCallbackRunning` check for shutdown again, compute the remaining wait and bracket one `rdKafkaConsumeBatchQueue` call through copying and releasing all members. Start the record wait budget at the first native read so initial callback contention cannot skip a ready read. Include subsequent lock waits in that same deadline. Exit the bracket and lock before any retry. Retry only `Right []`. In `src/Kafka/Internal/RdKafka.chs` a negative native count yields `Left code`, which must remain an error even for a timeout code. Return a nonempty slice immediately, including a partial batch. Document that a partial batch can now return before the caller's full timeout. Never run concurrent native batch reads, as explained in `mori://confluentinc/librdkafka`, project-relative `INTRODUCTION.md`, “Note on Batch consume APIs” (artifact URI pending).

[ExecPlan 22](22-remove-idle-callback-waits-from-batch-polling.md) moves the background thread's idle delay outside the callback lock. Preserve that change when present and rerun its `batch-ready` group for [BUG-2](../bug-reports/2-a-batch-poll-waits-a-fifth-of-a-second-for-the-callback-thread.md). This plan can proceed on the current loop, which still waits up to 100 ms inside the lock.

Repeat the idle race for attributed polls in both modes and for async batches. Run the five blocking paths with four simultaneous destroyers too. Require every caller to meet the bound, return after the poll and join the same cleanup. To prove that the count handles overlap, hold two async single-record workers at separate native boundaries. Let one finish and prove the other still prevents release. A sync batch on a healthy open consumer must return the existing singleton `KafkaBadSpecification` immediately without reading records.

Use the barriers in `test-integration/cbits/message_ownership.c` and the `cancelled` pattern in `test-integration/Kafka/Integration/PublicConsumerContractTest.hs`. Hold an actual message during copying, start a destroyer and confirm it is waiting before allowing the copy to finish. Check the exact record and one cleanup per member. In separate cases send cancellation at native return, observe the sender blocked on exception delivery, release the barrier and require `ThreadKilled`, balanced message counts and completed destruction. Test cancellation of an indefinite idle poll and an exception during batch decoding too. Bound all waits and open every barrier in cleanup.

To observe closed admission while a copy is held, use a bounded loop of zero-size batch probes until the state error replaces the live answer. These probes never need the callback lock. Check no release has started. Cancel the sole waiting destroyer, join it, verify admission stays closed, then retry destruction while the copy is still held. Require the retry to wait for the final poll and complete exactly once. Keep deliberate barrier delays out of the one-second idle measurement.

After observing closure, exercise all three APIs during the held drain and again after destruction. Also run a polling loop across shutdown and require at least 10,000 calls per API and mode starting after destroy returns. Use the worker registration above to count calls to the existing `rd_kafka_fatal_error` wrapper and all three read wrappers, including callback reads by that worker. Count attempts before forwarding, independently of any saved client pointer, so a call after release fails the child before touching freed memory. Require zero attempts and the exact shutdown results, including sync and invalid-size batches. Keep the fatal injection fixture's borrowed handle confined to its original lifetime.

Check ordinary empty waits of 0, 10 and 250 ms, counting native reads and their requested timeouts. Verify one nonblocking attempt at zero, no early positive timeout, multiple slices for 250 ms and completion within the existing three-second empty-batch test budget. Deliver a known record after observing an empty slice and check its offset and value. Exercise a partial batch, a full ready batch and the existing signed acquisition error control. Require the original socket, callback, fatal, pending-record and cancellation tests to pass.

Update the four public Haddocks in `src/Kafka/Consumer.hs`, shutdown guidance in `README.md`, [ADR-1](../adr/consumer-queue-and-teardown-ownership.md) and the serialization caveat in [ADR-18](../adr/polled-messages-have-one-scoped-owner.md). Spell out the admission boundary, acquired-result priority, late results and one-second idle bound under the tested conditions. Qualify the live fatal rule in [ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) so it stops at closed admission. User callbacks that block indefinitely, scheduler stalls and arbitrarily large in-progress copies cannot have a hard wall-clock guarantee. Applications still serialize graceful close with polls, and commits, seeks, explicit callback polling and other normal operations with teardown. Preserve repeatable close and destroy. Destruction from callbacks remains invalid. Update affected `docs/testing/coverage-matrix.json` entries and refresh evidence per `docs/testing/coverage.md`. Maintain ADR timestamps and `docs/adr/log.md`.

### Milestone 3 — Prove the ordering on the published client

Validate the complete candidate, including the broker suite, source distribution and scratch downstream build, before separately authorized publication. Save the tested commit and package version. Fetch the published tag and compare the commit before running the released check. Leave IR-5 open until both runs pass.

In `mori://shinzui/rdkafka-hs-kenshou` (all verification paths here and below are project-relative, artifact URIs pending), a cohort is a build with recorded dependency versions. Pin `cohort/released.project` and `cohort/released.json` to the published Hackage version, matching index dates that include it, and update the verification date. Rebuild after changing the worker and pins. Check the resolved package version, source and archive hash against the published package.

In `kenshou-rdkafka/client-rdkafka/Kenshou/Suite/Rdkafka/Consumer/Lifetime.hs`, use one atomic counter for `pollStart`, each destroy entry, `pollReturn` and each destroy return. Record events on the calling threads before reporting to the parent. Keep the two arrays in matching caller order. Capture destroy return immediately after the call, before the artificial delay used to test the ten-second limit. Keep the delay inside the existing duration measurement. Emit `pollStart`, `pollReturn`, `destroyStarts` and `destroyReturns` in the worker JSON. Fail if the answer is already available before releasing the destroyers. The integration tests supply native entry proof, since the worker's start signal only shows that its thread ran.

For the fixed release, enforce the result and strict order below in the scenario verdict and the destroy branch of `scripts/consumer-check.sh`. The direct scenario command bypasses that shell check. Preserve historical expectations for older pins, including `head` when applicable, selecting by pinned client identity. Keep the original process, assignment, four-caller and delay controls. Check missing events and reversed order fail. Preserve the eleven-second delay control's `destroy-slow` failure. Update the historical limitation in `docs/known-limits.md` for the verified release.

## Concrete Steps

From the library root run `nix develop` with Apple Container running. `just test-it` starts project-local Redpanda on port 39092. Run the first command at each milestone involving library changes. Require the new cases by name and the original destroy tests. If the `batch-ready` group exists, also run the integration recipe with the `/batch-ready/` filter. Run the remaining commands on the candidate.

```bash
just test-it '--test-options=-p /destroy/'
just test-it '--test-options=-p /fatal/'
just test-it '--test-options=-p /messages/'
just test
just test-it
just coverage
cabal build lib:rdkafka-hs
python3 scripts/check-coverage.py --allow-open
just docs-check
```

Require passing normal and coverage-instrumented suites. Follow [the coverage guide](../testing/coverage.md) to map the four functions to exact test names, review changed source locations in `dist-coverage/reports/misses.json` and check `dist-coverage/evidence.json`. Revalidate affected classifications before refreshing hashes. Report missing supplemental evidence separately. The development check permits open rows and does not certify broader compatibility.

At the clean, versioned library candidate before publication, save the output of these commands.

```bash
git rev-parse HEAD
awk '/^version:/ {print $2}' rdkafka-hs.cabal
```

After publication set `candidate` and `version` to those saved values in the same repository. Require the fetched tag to resolve to that exact commit. Use the qualified project name for the filesystem lookup on this Mori CLI.

```bash
git fetch origin "refs/tags/v${version}" &&
  test "$(git rev-parse 'FETCH_HEAD^{commit}')" = "$candidate"
```

In a fresh terminal open the verification checkout and enter its development shell.

```bash
verification=mori://shinzui/rdkafka-hs-kenshou
cd "$(mori path "${verification#mori://}")" && nix develop
```

After the pin and worker changes, run the following from that checkout. Stop if any build or check fails. Require each scenario to print `outcome=passed` and `exit=0`.

```bash
cabal update
just payload-lock released
just build-cohort released
just payload-check released
jq '.components[] | select(.id == "rdkafka-hs")' dist-released/cohort-identity.json
just scenario released rdkafka/consumer/concurrency/destroy-during-poll
just scenario released rdkafka/consumer/concurrency/destroy-during-poll --set consumer.poll-mode=sync
```

Set `async_run` and `sync_run` to the two printed `run=` directories and `version` to the saved version. Require `true` and exit zero. Each run must put the poll return after destruction starts and before the first destroy return.

```bash
jq -es --arg version "$version" --slurpfile build dist-released/cohort-identity.json '
  def ordered($mode):
    .summaries.verdicts["destroy-during-poll"] as $v |
    $v.worker as $w |
    .cohort == $build[0] and .outcome == "passed" and .exitCode == 0 and
    .fingerprint.nativeLibraries.librdkafka != null and
    .failures == [] and $v.labels == [] and $v.sabotaged == false and
    $v.client.package == "rdkafka-hs" and $v.client.version == $version and
    $v.pollMode == $mode and $v.pollTimeoutMillis == 5000 and
    $v.workerExit == "ExitSuccess" and $w.assigned == true and
    $w.destroyCallers == 4 and $w.destroyErrors == [] and
    ($w.destroyMillis | type == "number" and . >= 0 and . <= 10000) and
    $w.pollPending == true and $w.pollReturned == true and
    $w.pollAnswer == "KafkaResponseError RdKafkaRespErrState" and
    ($w.destroyStarts | type == "array" and length == 4) and
    ($w.destroyReturns | type == "array" and length == 4) and
    ([$w.pollStart, $w.pollReturn, $w.destroyStarts[], $w.destroyReturns[]] |
      all(type == "number") and (unique | length == 10)) and
    $w.pollStart < ($w.destroyStarts | min) and
    ($w.destroyStarts | min) < $w.pollReturn and
    $w.pollReturn < ($w.destroyReturns | min) and
    all(range(4); . as $i | $w.destroyStarts[$i] < $w.destroyReturns[$i]);
  $build[0].cohort == "released" and
  ([$build[0].components[] | select(.id == "rdkafka-hs") | .packages[] |
    select(.name == "rdkafka-hs" and .version == $version and
      .source.type == "hackage" and (.source.sha256 | test("^[a-f0-9]{64}$")))] |
    length == 1) and
  length == 2 and (.[0] | ordered("async")) and (.[1] | ordered("sync"))
' "$async_run/run-result.json" "$sync_run/run-result.json"
```

## Validation and Acceptance

AC-1 and AC-2 require the idle ordering, cleanup counts and one-second bound for both single-record APIs in both modes and async batches. Verify immediate sync batch rejection on a live consumer. AC-3 requires the documented errors and zero native calls during drain and after destruction. AC-4 requires consistent public documentation and the revised ownership rule. For AC-5 record the tag, tested commit, broker suite result, package identity, worker revision, both run directories and event orders in [IR-5](../improvement-requests/5-make-destroying-a-consumer-safe-while-another-thread-polls-it.md). Retain the verification project URI with each path. Update the request timestamp and `docs/improvement-requests/log.md`, then rerun `just docs-check` from the library root.

## Idempotence and Recovery

Retry an interrupted destroy on the same handle. Never free a client because a drain deadline expired. On test timeout preserve the stage and counters, release barriers and join workers within the child deadline. Use fresh topics and groups on retries. Preserve failed release runs. Rebuild and rerun after a pin or worker change. Never move a published tag.

## Interfaces and Dependencies

Keep public types, dependency bounds and the existing finalizer. Use the existing concurrency primitives and `GHC.Clock` from `base`. For shutdown let `err = KafkaResponseError RdKafkaRespErrState`. Return `Left err` from `pollMessage`, `Left (ConsumerMessageError err Nothing Nothing Nothing)` from `pollMessageAttributed` and `[Left err]` from `pollMessageBatch`. Apply these results to interrupted idle polls and all refused entries, including after destruction. Acquired results finish normally. Ordinary empty waits return `RdKafkaRespErrTimedOut` without origin for single reads and `[]` for batches.

## Revision note

2026-12-27 — Distinguished native errors from empty waits, added observed drain and release checks, and made both released runs verify the actual build and return order because a late poll could previously pass.
