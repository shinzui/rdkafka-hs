---
type: Friction Entry
title: "Buffer mutation control exceeds its process timeout"
description: "The complete public contract control took longer than the mutation runner allowed, preventing any buffer fault from running."
generated:
  by: "codex-cli/gpt-6.3-astra"
  at: "2026-12-28T21:48:07Z"
frictionId: FRIC-4
status: "resolved"
impact: detour
kind: tooling
origin: "mori://shinzui/rdkafka-hs"
affects: "mori://shinzui/rdkafka-hs"
plan: "docs/plans/27-reduce-the-processor-cost-of-single-record-consumer-polls.md"
workaround: "Allow five minutes only for the full unchanged public contract control. Preserve the timeout for every individual test and mutation."
resolution: "The full public contract control now has a five-minute process budget. All 326 tests passed in 187 seconds with their original per-test limits."
amended:
  - by: "codex-cli/gpt-6.3-astra"
    at: "2026-12-28T21:58:57Z"
    change: "Keep the complete control and preserve the two-minute limit for compiled faults."
---
# Buffer mutation control exceeds its process timeout

## Attempted

Run `just test-mutations buffer` against the private broker.

## Encountered

The unmodified binary built successfully. Its 324 serialized public contract tests take about 186 seconds in the regular run, but the runner stops the whole process after 120 seconds.

```text
Mutation process exceeded 120 seconds
```

## Workaround

Allow five minutes only for the full unchanged public contract control. Preserve the timeout for every individual test and mutation.
