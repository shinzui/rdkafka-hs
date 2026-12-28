# Bundle Update Log

## 2026-12-28

* **Update**: Mark BUG-1 fixed in the unreleased tree after checking both handoff protocols and replay through output EOF.

* **Update**: Mark BUG-2 fixed on the default branch after reproducing the delay and checking the repaired loop against a blocking rollback.

## 2026-12-27

* **Update**: Linked BUG-1, BUG-2 and BUG-3 to ExecPlans 21, 22 and 23 respectively. All three remain reported.

## 2026-12-26

* **Addition**: BUG-3 reports that a consumer in the default callback poll mode is sometimes handed nothing of a partition it was assigned, because librdkafka drops the start of the partition's fetching or the resume the rebalance callback asks for.


* **Addition**: BUG-2 reports that pollMessageBatch waits about a fifth of a second for the consumer's callback thread in the default callback poll mode, however many records are ready.


* **Addition**: BUG-1 reports that a consume-transform-produce transaction open across a rebalance commits in the default callback poll mode, and its batch is committed twice.

* **Adoption**: Adopt the `bug-reports` profile (`coordination.bugReports`) from https://raw.githubusercontent.com/shinzui/okf-profiles/v0.23.0/package.dhall sha256:a3343fd47e2cc51907ae81ccaec2f3957e048e37545df7ecb0bcac8604d4cab0.
