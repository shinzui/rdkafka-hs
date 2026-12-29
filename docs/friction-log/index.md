---
okf_version: "0.2"
---

# Files

- [profile.dhall](profile.dhall)

# Friction Entry

- [Existing request origins are missing from the local plan registry](1-existing-request-origins-are-missing-from-the-local-plan-registry.md) - The registry cannot resolve five origin links, so release evidence requires a separate source check.
- [Local poll comparisons share a cohort plan hash](2-local-poll-comparisons-share-a-cohort-plan-hash.md) - Distinct local source archives with the same Cabal versions and flags produced the same plan hash, requiring a separate comparison replay.
- [Downstream replay selected the library as a test target](3-downstream-replay-selected-the-library-as-a-test-target.md) - The package replay command stopped before running any downstream tests.
- [Buffer mutation control exceeds its process timeout](4-buffer-mutation-control-exceeds-its-process-timeout.md) - The complete public contract control took longer than the mutation runner allowed, preventing any buffer fault from running.
- [Cohort validation rejects local Git source URLs](5-cohort-validation-rejects-local-git-source-urls.md) - A local candidate built with Cabal but the cohort schema rejected its file URL before identity verification.
