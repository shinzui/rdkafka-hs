---
type: Friction Entry
title: "Local poll comparisons share a cohort plan hash"
description: "Distinct local source archives with the same Cabal versions and flags produced the same plan hash, requiring a separate comparison replay."
generated:
  by: "codex-cli/gpt-6.3-astra"
  at: "2026-12-28T20:38:59Z"
frictionId: FRIC-2
status: "accepted"
impact: detour
kind: interface
origin: "mori://shinzui/rdkafka-hs"
affects: "mori://shinzui/kenshou"
plan: "docs/plans/27-reduce-the-processor-cost-of-single-record-consumer-polls.md"
workaround: "Replay the same run directories with --vary control. Verify the different executable and archive digests independently and reserve release comparisons for published cohorts."
resolution: "Equal package plans are expected for these exploratory builds. Checking source and executable digests distinguishes them without changing the release policy."
amended:
  - by: "codex-cli/gpt-6.3-astra"
    at: "2026-12-28T21:43:18Z"
    change: "Document local replay and retain cohort comparisons for published builds."
---
# Local poll comparisons share a cohort plan hash

## Attempted

Compare locally archived before27 and after27 with just bench-pairs drain-throughput 5.

## Encountered

All ten trials passed but comparison with --vary cohort exited 2 because both local package plans hash to c191a8096de3b7e5a4adc088acc22c539e653e73b297be21217671033a21b123.

```text
kenshou compare: each varying axis must have one distinct value per arm
```

## Workaround

Replay the same run directories with --vary control. Verify the different executable and archive digests independently and reserve release comparisons for published cohorts.
