---
okf_version: "0.2"
---

# Files

- [profile.dhall](profile.dhall)

# Bug Report

- [A rebalance during an open transaction commits a batch twice](1-a-rebalance-during-an-open-transaction-commits-a-batch-twice.md) - With a consumer in the default callback poll mode, commitOffsetMessageTransaction sends offsets under a group membership the records were not read under, so a consume-transform-produce transaction that is open across a rebalance commits, and its batch is committed a second time.
