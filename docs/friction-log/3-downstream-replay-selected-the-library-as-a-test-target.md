---
type: Friction Entry
title: "Downstream replay selected the library as a test target"
description: "The package replay command stopped before running any downstream tests."
generated:
  by: "codex-cli/gpt-6.3-astra"
  at: "2026-12-28T21:42:35Z"
frictionId: FRIC-3
status: "resolved"
impact: nuisance
kind: documentation
origin: "mori://shinzui/rdkafka-hs"
affects: "mori://shinzui/rdkafka-hs"
plan: "docs/plans/27-reduce-the-processor-cost-of-single-record-consumer-polls.md"
workaround: "Select the component explicitly with `cabal test test:kafka-effectful-test`."
resolution: "Plan 27 now selects test:kafka-effectful-test and checks the library version and source path. All 44 downstream tests passed."
amended:
  - by: "codex-cli/gpt-6.3-astra"
    at: "2026-12-28T21:43:20Z"
    change: "Select the downstream test component explicitly so Cabal runs the intended suite."
---
# Downstream replay selected the library as a test target

## Attempted

Run `cabal test kafka-effectful` in the disposable checkout of `mori://shinzui/kafka-effectful` after the example build.

## Encountered

Cabal resolved the target to the library. The test suite has a different name.

```text
The test command is for running test suites, but the target 'kafka-effectful' refers to the library kafka-effectful from the package kafka-effectful-0.3.1.0.
```

## Workaround

Select the component explicitly with `cabal test test:kafka-effectful-test`.
