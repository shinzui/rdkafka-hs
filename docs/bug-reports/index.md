---
okf_version: "0.2"
---

# Files

- [profile.dhall](profile.dhall)

# Bug Report

- [A rebalance during an open transaction commits a batch twice](1-a-rebalance-during-an-open-transaction-commits-a-batch-twice.md) - With a consumer in the default callback poll mode, commitOffsetMessageTransaction sends offsets under a group membership the records were not read under, so a consume-transform-produce transaction that is open across a rebalance commits, and its batch is committed a second time.
- [A batch poll waits a fifth of a second for the callback thread](2-a-batch-poll-waits-a-fifth-of-a-second-for-the-callback-thread.md) - In the default callback poll mode pollMessageBatch takes, twice, the lock the consumer's callback thread holds for a tenth of a second at a time, so each call takes about 200 ms however many records are ready, and a consumer that reads in batches of 500 gets about 2,400 records a second.
- [An assigned partition is sometimes never read in the default callback poll mode](3-an-assigned-partition-is-sometimes-never-read-in-the-default-callback-poll-mode.md) - In the default callback poll mode the rebalance callback pauses and resumes every partition it has just assigned, while librdkafka starts those partitions from its own thread. When the two cross, librdkafka drops either the start of a partition's fetching or the resume, no call reports an error, and the consumer is handed nothing of that partition until the group rebalances again.
