---
type: Friction Entry
title: "Existing request origins are missing from the local plan registry"
description: "The registry cannot resolve five origin links, so release evidence requires a separate source check."
generated:
  by: "codex-cli/gpt-6.3-astra"
  at: "2026-12-28T05:25:38Z"
frictionId: FRIC-1
status: "accepted"
impact: nuisance
kind: tooling
origin: "mori://shinzui/rdkafka-hs"
affects: "mori://shinzui/mori"
plan: "docs/plans/26-avoid-allocating-fatal-error-text-buffers-during-consumer-polls.md"
workaround: "Keep the canonical origins. Confirm the referenced files within mori://shinzui/shoko and mori://shinzui/rdkafka-hs-kenshou on disk and validate the bundle separately."
resolution: "Retain the verified canonical references until the originating projects expose their plans to the registry. The strict OKF bundle gate and direct checks of the four origin files passed."
amended:
  - by: "codex-cli/gpt-6.3-astra"
    at: "2026-12-28T05:25:44Z"
    change: "Accept the registry limitation for Plan 26 after checking the referenced plans directly."
---
# Existing request origins are missing from the local plan registry

## Attempted

Validate all improvement requests after closing IR-6 with the command mori improvement-requests validate --path .

## Encountered

The strict OKF bundle check passes. Mori returns ArtifactNotFound for the origins of IR-2 through IR-6, including after refreshing the verification checkout registration.

## Workaround

Keep the canonical origins. Confirm the referenced files within mori://shinzui/shoko and mori://shinzui/rdkafka-hs-kenshou on disk and validate the bundle separately.
