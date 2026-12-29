# Bundle Update Log

## 2026-12-29

* **Completion**: IR-4 shipped in 1.2.0.0. The Git and Hackage workers each committed three mixed batches with one offset call per batch and zero lag.

* **Update**: Record IR-4 local candidate and mixed commits on Redpanda. Published release verification remains open.

## 2026-12-28

* **Update**: Linked IR-7 to ExecPlan 27 for single-record poll performance. The request remains proposed.


* **Completion**: IR-6 shipped in 1.1.0.1. Both controlled workloads passed their allocation limits. All 40 trials were verified and both comparisons were recomputed.

* **Addition**: IR-7 tracks the single-record throughput and CPU regressions measured on 1.1.0.1 after the poll allocation fix.

## 2026-12-27

* **Update**: Record the tested Git candidate and local allocation results for IR-6. Release verification and controlled comparisons remain open.


* **Update**: Linked IR-4 to ExecPlan 24 for transactional offsets, IR-5 to ExecPlan 25 for safe consumer destruction and IR-6 to ExecPlan 26 for poll allocation. All three requests remain proposed.

* **Update**: IR-6 gains the comparison repeated on a controlled machine: under the release policy of mori://shinzui/rdkafka-hs-kenshou a drain with pollMessage regresses by 25.3% in records a second, 26.1% in processor time and 193.6% in bytes a record, and the fixed-rate end-to-end workload by 48.0% in bytes a record alone.

## 2026-12-26

* **Addition**: IR-6 requests that the consumer's polls ask for a raised fatal error without the 8 KiB text buffer they allocate on every call.


* **Addition**: IR-5 requests that destroyConsumer end or wait for polls in progress before it frees the native client, so a service need not serialize a destroy with a poll itself.

* **Addition**: IR-4 requests a transaction function that sends the offsets of several partitions in one call; on Redpanda v26.2.1 a second commitOffsetMessageTransaction in one transaction is refused.

## 2026-10-23
* **Completion**: IR-3 completed by rdkafka-hs v1.0.0.1 (commit 45d9e21ad3c72b56c482173e17ca3fa2bd8b1bc7); a Shoko clone pinned to the release passes its wire-header-order spike.
* **Addition**: IR-3 requests preserving consumed header wire order; the Shoko released-client spike found reversed duplicate-header semantics in v1.0.0.0.

## 2026-10-22
* **Completion**: IR-1 and IR-2 completed by rdkafka-hs v1.0.0.0 (commit 63031a21d070819fe89afbacb6ce76238816748f); a kafka-effectful clone pinned to the tag builds and passes its tests.
* **Update**: IR-2: implemented in rdkafka-hs by newAssignedConsumer, pollMessageAttributed and destroyConsumer, with integration evidence for AC-1 to AC-4; AC-5 awaits the first tagged release.
* **Update**: IR-1: implemented in rdkafka-hs by setConsumerQueueIOEvent with integration evidence for AC-1 and AC-2; AC-3 awaits the first tagged release.
* **Update**: IR-2 AC-5 now targets a tagged release of rdkafka-hs at https://github.com/shinzui/rdkafka-hs, the fork's maintained successor; request identity and origin are unchanged.

## 2026-10-21
* **Addition**: IR-2 requests assign-only consumer construction, partition-attributed per-message errors, and deterministic client destruction for Shōko's bounded Kafka observer.

## 2026-09-30
* **Addition**: IR-1 requests a binding for librdkafka's queue event notification so consumers can wait for records without polling on a timer.
* **Bootstrap**: Establish the improvement-request bundle under the shared coordination.improvementRequests profile.
