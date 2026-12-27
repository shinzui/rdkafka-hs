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
---

# Make consumer destruction safe during record polls

This ExecPlan is a living document. The sections Progress, Surprises & Discoveries,
Decision Log, and Outcomes & Retrospective must be kept up to date as work proceeds.
If durable project context changes, update or create ADRs in docs/adr/ in the same change.
Record friction met while implementing in the friction-log bundle as it occurs (see FRICTION.md).


## Purpose / Big Picture

A service shutting down while its worker waits for Kafka should be able to call `destroyConsumer` immediately. [IR-5](../improvement-requests/5-make-destroying-a-consumer-safe-while-another-thread-polls-it.md) observed a five-second poll outliving a client destroyed after half a second. End idle polls promptly, let every admitted poll finish using native resources before freeing them, and give later polls a predictable result without touching the client.

## Progress

- [ ] An observed in-flight poll finishes before native destruction and a 30-second idle wait permits shutdown within one second.
- [ ] Both callback modes pass the concurrency, cancellation, late-poll and ordinary polling checks with the documented results.
- [ ] The published release passes the broker suite and demonstrates poll completion before destroy returns in both verification runs.

## Surprises & Discoveries

## Decision Log

On 2026-12-27, choose a per-consumer count and waits of at most 50 ms inside a longer poll. A single wake-up can miss a thread that has entered Haskell but has yet to block in C. Short waits also cover more than one waiting thread. Use the existing `KafkaResponseError RdKafkaRespErrState` for an idle poll ended by destruction or one refused entry. This distinguishes shutdown from an ordinary timeout.

Keep the healthy synchronous batch restriction. A synchronous batch request already returns immediately. Test that result on an open consumer and the shutdown result once destruction starts. Adding synchronous batch consumption would change a separate API contract.

## Outcomes & Retrospective

## Context and Orientation

In `src/Kafka/Consumer.hs`, `pollMessage` and `pollMessageAttributed` use the client's own queue in synchronous mode and a separate message queue in asynchronous mode. Async `pollMessageBatch` also takes the callback lock. `withForeignPtr` keeps a Haskell pointer reachable during use, but `finalizeForeignPtr` explicitly frees its resource even if another thread still holds a reference.

`KafkaConf` in `src/Kafka/Internal/Setup.hs` has an `MVar`, a synchronized cell used as a lock, for lifecycle operations. `destroyConsumer` holds it across stopping callback polling, clearing copied messages, releasing the queue and finalizing the client. Application polls do not participate. Holding that lock for an entire poll would make destruction wait for the caller's timeout.

[ADR-1](../adr/consumer-queue-and-teardown-ownership.md) requires one synchronous destruction, repeatable cleanup, and a separate graceful close. [ADR-15](../adr/native-clients-own-persistent-haskell-callback-bridges.md) keeps callbacks alive through shutdown. [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) scopes copying and release of every native message. [ADR-25](../adr/manual-sync-callback-polling-preserves-records.md) preserves copied records in arrival order. [ADR-6](../adr/consumer-fatal-errors-are-surfaced-in-band.md) gives raised fatal errors priority on a live client. [ADR-22](../adr/async-consumers-require-a-threaded-runtime.md) requires the threaded runtime for async consumers and retains sync batch rejection. [ADR-5](../adr/integration-tests-run-against-a-project-local-redpanda.md) confines broker tests to private fixtures. [ADR-2](../adr/release-validation-before-publication.md) requires a verified published tag before completion.

## Plan of Work

### Milestone 1 — Admit polls and drain them before release

Start with `pollMessage` in both modes. In `test-integration/Kafka/Integration/DestroyTest.hs` use an assigned empty topic and a fresh group from `test-integration/Kafka/TestEnv.hs`. In `test-integration/cbits/message_ownership.c` observe application entry into `rd_kafka_consumer_poll` or `rd_kafka_consume_queue` for this fixture, distinguishing the background consumer poll. Expose synchronization through `test-integration/Kafka/MessageTestSupport.hs`. Use the existing `rd_kafka_destroy_flags` observer in `test-integration/cbits/callback_lifetime.c` to detect early destruction. Run the race in an isolated test process with a parent deadline so a hang or crash fails the test. A safe initial control pauses the test before real destruction, records an active poll and lets it finish before permitting release.

Add a shared poll state to `KafkaConf` in `newKafkaConf`. Update positional matches in `src/Kafka/Internal/Setup.hs`, `src/Kafka/Consumer.hs`, `src/Kafka/Consumer/Callbacks.hs`, `src/Kafka/Producer.hs` and any others found by the build. Use a strict `IORef` holding a stopping flag and active count, plus one initially empty `MVar ()` signalled when the last active poll exits during shutdown. Change flag and count together with `atomicModifyIORef'`. Under `mask`, either reject entry or increment and install `finally` cleanup before restoring the caller's exception state. Decrement exactly once even on cancellation. Use `tryPutMVar` to signal without blocking. Keep the state free of native pointers.

Start admission before `withForeignPtr`, `pollFatalError`, queue lookup and buffered delivery. End it only after all copying, native cleanup and result construction. In the existing serialized destroy path atomically close admission first. If the returned count is positive, wait with `readMVar` for drain. Hold neither the callback lock nor a lock needed by poll exit during this wait. Poll exit must never take the lifecycle lock. After drain, disable callback polling, clear pending messages, release the queue and finalize as today. Publish `ClientDestroyed` last. Keep the stopping flag set even if a waiting destroyer is cancelled and the lifecycle cell is restored. A later destroyer can finish without reopening admission or losing the signal.

In `src/Kafka/Consumer.hs` use a monotonic clock to compute one deadline for a positive timeout. Limit each native wait to 50 ms or the remaining time, whichever is shorter. Round remaining fractions up to milliseconds and avoid overflow. A zero timeout makes one nonblocking attempt. Preserve indefinite waits by repeating finite slices until interrupted or data arrives. Keep the common short-timeout path to one call. After an empty slice check for shutdown before retrying. Report the ordinary timeout only at the caller's deadline. Use `withPolledMessage` in `src/Kafka/Consumer/Convert.hs` to distinguish a null timeout from a real message carrying an error. Preserve any real record or error already acquired, including its origin. Check shutdown before every new slice. Verify the first two idle races using the focused command below.

### Milestone 2 — Extend the contract and test its boundaries

Share admission and waiting across the attributed and batch entry points. On a live client retain fatal priority, pending-message order, batch size validation, sync rejection and ordinary empty batch results. For async batches use the existing callback exclusion and release bracket for each bounded native read. Release the callback lock between waits. Recheck the stop flag after acquiring it. Never recurse while holding the lock. Retry only empty successes, return a nonempty batch promptly and release every member on exceptions. Keep background polling and explicit `pollConsumerEvents` separate. Coordinate with [ExecPlan 22](22-remove-idle-callback-waits-from-batch-polling.md), which moves the background thread's idle delay outside the callback lock. Preserve that scheduling change when present and rerun its ready-batch tests for [BUG-2](../bug-reports/2-a-batch-poll-waits-a-fifth-of-a-second-for-the-callback-thread.md).

For each supported blocking path, observe entry into a 30,000 ms idle poll, then trigger destruction 500 ms after polling begins. Require the worker's returned result before destroy returns and the native observer to see zero active users before queue or client release. Record monotonic completion times and enforce a one-second budget from destroy entry, consistent with the existing silent-broker socket test. Repeat with four destroyers, overlapping polls, cancellation during acquisition and a destroyer interrupted while waiting. Hold a real message at the copy boundary, prove destruction waits, then release it and require one cleanup. Test a short normal timeout, a longer empty wait spanning several slices, delivery during a later slice and cancellation of an indefinite wait. Bound all test waits and open every test barrier in cleanup.

During a held drain, start new polls. Run a polling loop across shutdown and at least 10,000 subsequent calls per API and mode. Share a single test wrapper for `rd_kafka_fatal_error` in `test-integration/cbits/message_ownership.c` with [ExecPlan 26](26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls.md). Count native fatal probes, consumer, queue and batch reads from the application separately from background activity. Require no native access on rejected calls. Include an open sync batch control and a stopped sync batch case. Check that the original socket, callback, fatal, pending-record and cancellation tests still pass.

Update the four public Haddocks in `src/Kafka/Consumer.hs`, shutdown guidance in `README.md`, [ADR-1](../adr/consumer-queue-and-teardown-ownership.md) and the serialization caveat in [ADR-18](../adr/polled-messages-have-one-scoped-owner.md). Explain the one-second idle bound under the tested conditions. User callbacks that block indefinitely, scheduler stalls and arbitrarily large in-progress copies cannot have a hard wall-clock guarantee. Other operations including graceful close still require application serialization. Destruction from callbacks remains invalid. Update affected `docs/testing/coverage-matrix.json` entries and refresh evidence per `docs/testing/coverage.md`. Maintain ADR timestamps and `docs/adr/log.md`.

### Milestone 3 — Prove the ordering on the published client

After separate release authorization, verify the published tag resolves to the candidate that passed the full integration suite. In `mori://shinzui/rdkafka-hs-kenshou` (project-relative files below, artifact URIs pending), pin `cohort/released.project` and `cohort/released.json` to the published package. A cohort is a build with recorded dependency versions. Check the rebuilt identity.

The worker in `kenshou-rdkafka/client-rdkafka/Kenshou/Suite/Rdkafka/Consumer/Lifetime.hs` currently waits for all destroyers before inspecting the poll answer. Separate durations start at different times. Add ordered completion events from a shared monotonic clock or counter at the poll's return and each destroyer's return. Require poll completion before the earliest destroy completion in `scripts/consumer-check.sh` for the fixed client. Keep the process-exit, four-caller and delay controls. Record the tag, commit, worker revision, both run paths and event order in IR-5.

## Concrete Steps

From the repository root enter `nix develop` with Apple Container running. `just test-it` starts project-local Redpanda on port 39092. Run the focused group at each stage and the full suite on the candidate.

```bash
just test-it '--test-options=-p /destroy/'
just test-it '--test-options=-p /fatal/'
just test
just test-it
just docs-check
```

For release verification start from a fresh shell and use the verification repository's development environment.

```bash
cd "$(mori path mori://shinzui/rdkafka-hs-kenshou)"
nix develop
just build-cohort released
just scenario released rdkafka/consumer/concurrency/destroy-during-poll
just scenario released rdkafka/consumer/concurrency/destroy-during-poll --set consumer.poll-mode=sync
```

Inspect `.summaries.verdicts["destroy-during-poll"].worker` in the `run-result.json` of each printed `run=` directory. Expect `pollReturned` true, the state error, no destroy errors and the ordering described above.

## Validation and Acceptance

AC-1 and AC-2 require completion before release and bounded destruction for both single-record APIs in both modes and async batches. For sync batches verify immediate rejection on a live consumer. AC-3 requires all late polls to return the documented error with zero native calls. AC-4 requires consistent public documentation and the revised ownership rule. AC-5 needs both released runs and the tagged broker suite. A surviving process or a passing historical verdict alone cannot prove ordering.

## Idempotence and Recovery

Retry an interrupted destroy on the same handle. Never free a client because a drain deadline expired. On test timeout preserve the stage and counters, release test barriers and join the workers. Use fresh run-scoped topics and groups for retries. Leave the request open until release proof exists.

## Interfaces and Dependencies

Keep public types and the existing finalizer. For shutdown let `err = KafkaResponseError RdKafkaRespErrState`. Return `Left err` from `pollMessage`, `Left (ConsumerMessageError err Nothing Nothing Nothing)` from `pollMessageAttributed` and `[Left err]` from `pollMessageBatch`. Apply these to interrupted idle polls and all refused entries, including after destruction. Existing acquired results finish normally. Use the existing concurrency primitives and `GHC.Clock` from `base`. Coordinate the admission check with [IR-6](../improvement-requests/6-poll-for-records-without-allocating-a-buffer-for-a-fatal-error-s-text.md) so the live fatal check stays inside admission without adding a text allocation.
