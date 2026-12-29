---
type: Friction Entry
title: "Cohort validation rejects local Git source URLs"
description: "A local candidate built with Cabal but the cohort schema rejected its file URL before identity verification."
generated:
  by: "codex-cli/gpt-6.3-astra"
  at: "2026-12-29T01:27:17Z"
frictionId: FRIC-5
status: "accepted"
impact: detour
kind: interface
origin: "mori://shinzui/rdkafka-hs"
affects: "mori://shinzui/kenshou"
plan: "docs/plans/24-send-offsets-for-multiple-partitions-in-one-transaction-call.md"
workaround: "Use https://plan24.invalid/rdkafka-hs.git as an explicitly local alias in both disposable descriptors and a process-scoped Git insteadOf mapping to the candidate checkout. Check the commit independently and keep remote proof open."
resolution: "Keep local verification distinct from remote proof by checking the resolved Git revision and archive digest behind an explicit local alias."
amended:
  - by: "codex-cli/gpt-6.3-astra"
    at: "2026-12-29T01:29:46Z"
    change: "The disposable checkout passed identity validation and resolved the same commit and archive as the library checks."
---
# Cohort validation rejects local Git source URLs

## Attempted

Run just build-cohort head in a disposable checkout of mori://shinzui/rdkafka-hs-kenshou with the candidate pinned to a local Git source.

## Encountered

Cabal built the selected commit. The cohort schema requires every Git location to start with https://.

```text
cohort/head.json::$.components[0].source: {'type': 'git', 'location': 'file://<local-checkout>', 'rev': '5643803a2aed90688a08e5e2076ac20aa46f8851'} is not valid under any of the given schemas
```

## Workaround

Use https://plan24.invalid/rdkafka-hs.git as an explicitly local alias in both disposable descriptors and a process-scoped Git insteadOf mapping to the candidate checkout. Check the commit independently and keep remote proof open.
