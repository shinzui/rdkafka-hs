---
type: Architecture Decision Record
title: Transactional offsets use the read membership
description: Fence async transactional offset sends with the reading consumer's assignment and preserve a recovery path through opaque transaction records.
timestamp: 2026-12-29T01:21:24Z
generated:
  by: codex-cli/gpt-6.3-astra
  at: "2026-12-28T23:14:05Z"
docId: ADR-28
status: Accepted
date: 2026-12-28
originatingPlan: docs/plans/21-fence-transactional-offset-sends-across-consumer-rebalances.md
---

# Transactional offsets use the read membership

## Context

A background rebalance can change an async subscriber's membership between
polling input and staging offsets. The same member can retain a partition.
Looking up its current generation at send time can therefore authorize work
from an earlier generation. [ExecPlan 21](../plans/21-fence-transactional-offset-sends-across-consumer-rebalances.md)
reproduces this for eager and cooperative assignments.

## Decision

Give each async subscriber an identity and an increasing local assignment
number. Invalidate before handling any rebalance, manual replacement or
shutdown. Publish only after checked assignment and routing, including empty
cooperative additions. Copy group, generation, member and optional instance
once per assignment. Preserve exact string bytes because native deserialization
can reject non-ASCII group names. Keep no borrowed pointers or client roots.

An opaque `TransactionRecord` carries that identity, number and shared copy.
A public `ConsumerRecord` can be reconstructed. Require its original reader
and allow plain sends only while every delivery could have come from one
current assignment. Include wrapped polls because callers can extract plain
records. Synchronous and exclusively manual consumers retain live lookup.

Explicit next positions carry no assignment evidence. Treat the entire
list as one plain send under one membership, even when the caller derived
positions from wrapped records. Validate all topic and partition identities
before authorization. Only record helpers add one to the offset. One native
call also works on Redpanda 26.2.1, which can reject a second offset send
in the same transaction. [ExecPlan 24](../plans/24-send-offsets-for-multiple-partitions-in-one-transaction-call.md)
covers both visibility and handoff during a list send.

Reject missing or stale evidence before allocating a list. Otherwise rebuild
temporary metadata from the copy and send outside the callback lock. Preserve
native error flags and [scoped ownership](transaction-errors-are-decoded-within-native-ownership.md).
Recheck membership after native success. A local rejection requires abort,
including when the native call has already staged offsets.

## Consequences

After abort, discard buffered work. Wrapped users can rewind under stable
ownership and poll again. Plain users must recreate the reader in the same
group. Successful staging alone does not commit progress. Broker enforcement
beyond the local check depends on negotiating TxnOffsetCommit v3 or later.
Callers serialize sends with teardown.
