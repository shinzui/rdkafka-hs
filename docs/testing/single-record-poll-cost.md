# Single-record poll cost on Apple Silicon

[Plan 27](../plans/27-reduce-the-processor-cost-of-single-record-consumer-polls.md) measures the cost of draining an existing backlog. These are exploratory workstation results from 2026-12-28 UTC. [IR-7](../improvement-requests/7-reduce-the-processor-cost-of-single-record-consumer-polls.md) requires a separate published-client comparison on the calibrated Linux cell.

The combined build (`both27`, `cf83dc3`) reduced mean CPU time from 4,243 to 2,875 ns/record against the starting checkout. Throughput rose from 387,618 to 626,758 records/s and allocation fell from 7,045 to 4,586 bytes/record. The [measurement record](single-record-poll-cost.json) includes source and executable identities, timestamps, run IDs and paired intervals. Compare within a row because the same controls varied between series.

## Controls

The published release used 574 more process CPU ns/record than hw-kafka-client locally. The later checkout added 717 bytes/record over the release. Its CPU interval includes zero, so these data cannot assign a CPU penalty to poll admission, sliced waits or the background callback schedule. The original cell gap was 1,534 ns/record on different hardware. Neither experiment prices an individual safety check.

Each row below covers five interleaved pairs. The three columns show the **second build minus the first**, with paired 95% intervals. Throughput has the opposite sign to the harness's adverse difference. CPU includes native threads. Allocation counts Haskell heap bytes. The exploratory policy uses a stricter allocation ratio than the release policy.

| First → second | CPU ns/record | Records/s | Bytes/record |
|---|---:|---:|---:|
| hw-baseline → released | +574 [434, 713] | −119,514 [−139,352, −99,676] | +382 [356, 407] |
| released → before27 | +121 [−58, 300] | −33,958 [−61,633, −6,283] | +717 [697, 738] |
| before27 → after27 (topic only) | −448 [−608, −288] | +82,448 [53,844, 111,052] | −2,458 [−2,484, −2,432] |
| before27 → queue27 | +145 [58, 232] | −15,490 [−30,001, −979] | −126 [−144, −107] |
| before27 → leaf27 | −812 [−1,025, −599] | +138,379 [111,418, 165,340] | −4 [−17, 8] |
| before27 → both27 | −1,367 [−1,570, −1,165] | +239,139 [155,764, 322,514] | −2,460 [−2,476, −2,444] |
| hw-baseline → both27 | −758 [−1,061, −455] | +161,195 [110,610, 211,780] | −1,360 [−1,397, −1,322] |

The last series averaged 496,534 versus 657,729 records/s, 3,570 versus 2,812 CPU ns/record and 5,939 versus 4,579 bytes/record. All three exploratory checks passed. The paired adverse ratios were 0.756 [0.697, 0.819] for throughput, 0.786 [0.712, 0.868] for CPU and 0.771 [0.765, 0.777] for allocation. The harness divides baseline by candidate for throughput and candidate by baseline for the costs.

## What changed

The generated topic accessor used `peekCString` to decode a list of characters, then `readTopic` packed that list into `Text`. This happens even when the application does nothing with the topic. The isolated change in `f4a34bd` copies the bytes within the existing message bracket and decodes ASCII directly. Other bytes still use the existing foreign encoding. This shared decoder also serves producer reports. The drain times only consumption, after preloading. Topic length affects the saving.

The polling thread lost its sampled decoder frames. In the uninstrumented trials mean CPU fell from 3,650 to 3,203 ns/record and throughput rose from 442,964 to 525,412 records/s. Both historical clients used the character list. The differential establishes a saving on the current checkout and leaves the cause of the historical difference unresolved.

The isolated queue trial (`736ea47` in a disposable clone) selected the queue once after checking for fatal errors and skipped the pending buffer when a separate queue existed. Only the synchronous branch of `pollConsumerEvents'` appends copies. The queue is installed before the callback loop starts. Immediate destruction drains admitted polls before releasing it, whereas graceful close still requires caller serialization. This edit saved some allocation but increased CPU and reduced throughput, so it was discarded.

The accessor trial (`dd031c7` in a disposable clone) changed the calling convention for the two bounded native field reads as one experiment. The generated imports confirm that the fatal query, header parsing and both queue operations remain safe. [ADR-18](../adr/polled-messages-have-one-scoped-owner.md) records the lifetime constraints. The reduction in `threadPaused` samples is consistent with fewer runtime handoffs. Only the uninstrumented pairs quantify the saving. These figures cannot separate the two field reads or be added to the decoder saving to predict the combined result.

## Allocation limits

The default idle comparison measured 4,036.80 bytes/poll over 1,727 polls for hw-baseline (`CvqhBB`) and 4,478.25 over 1,746 for both27 (`JjLZTD`). The absolute difference of 441.44 was within 1,024. The default million-record drain (`XCeShy`) used 4,547.70 bytes/record, below 7,168. The plan's check passed on unrounded values.

Idle results are sensitive to garbage collection. Cumulative allocation is updated at collections, so a collection near the end of a short window can change the estimate substantially. No idle poll decodes a record. The decoder alone exceeded the idle limit twice (+5,668 and +6,279 bytes/poll). The queue trial also exceeded it (+5,742). An extra diagnostic with `GHCRTS=-A128k` on both arms measured 3,762.15 versus 5,521.08 bytes/poll (`VuqVzp` and `WBwoFZ`). That difference of 1,758.93 exceeds the limit under the smaller allocation area. The default result provides no guarantee under other runtime settings.

Two preliminary inlining experiments failed to resolve this sensitivity. Inlining `waitForRecords` alone (`wait27`) added 6,419 bytes/poll against the default baseline. Inlining that function, `withRecordPoll`, `fromMessagePtrAttributed` and `withPolledMessage` on top of both27 (`inline27`) gave +427 by default and +1,740 with the smaller allocation area. Neither experiment advanced to paired drains.

## Profiles

The sampling copy wrote markers immediately around the measured loop. Each two-second capture requested a 1 ms interval and finished before the end marker. Counts are observed leaf samples, including time blocked. The main thread contained the consume and message-header stacks. The table separates its runtime `threadPaused` frames, garbage collection, encoding (`UTF8`, `peekCString`, `unpackCString`), kernel waits and unresolved GHC local labels. Other columns sum samples across threads and show identified kernel waits over total samples. Native workers have an `rdk:` name. Other workers include the ticker and Haskell callback threads. Raw stacks retain symbols and offsets. Local labels cannot reliably identify inlined operations.

| Capture | Main | threadPaused | GC | Encoding | Waiting | Local labels | Native waits/total | Other waits/total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| hw-baseline.iySX3S | 338 | 139 | 9 | 14 | 36 | 66 | 1274/1352 | 5306/5407 |
| released.e1Egbd | 364 | 173 | 17 | 10 | 34 | 45 | 1379/1456 | 5735/5824 |
| profileBefore27.GNhtml | 374 | 167 | 18 | 5 | 25 | 57 | 1433/1496 | 5539/5610 |
| profile-after27.FGtW3a | 372 | 207 | 19 | 0 | 17 | 22 | 1406/1488 | 5090/5207 |
| profile-queue27.c3k4Vd | 305 | 151 | 10 | 8 | 32 | 43 | 1166/1220 | 4512/4575 |
| profile-leaf27.UJbBQd | 212 | 74 | 12 | 11 | 20 | 28 | 781/848 | 3105/3180 |
| profile-both27.FJpeio | 336 | 150 | 10 | 0 | 27 | 44 | 1267/1344 | 4914/5040 |

## Reproduction and identity

Use the Bash functions and exact setup in [Plan 27](../plans/27-reduce-the-processor-cost-of-single-record-consumer-polls.md#concrete-steps). The verification suite is `mori://shinzui/rdkafka-hs-kenshou` at `6d997732e3e930ba565f3854ca415049286b87e8` with `mori://shinzui/kenshou` at `16427a305cc054f327cf7d8664a452f23d4d56ee` (revision URIs pending). The baseline is hw-kafka-client 5.3.0, the release is rdkafka-hs 1.1.0.1, and `before27` is `de4d968`. The historical descriptors select network 3.2.17.0 and 3.2.18.0 respectively. All local variants use the latter.

Use GHC 9.12.4 with Cabal's -O1 profile, threaded, loaded librdkafka 2.15.0 and a private Redpanda v26.2.1 per run. The benchmark sets four capabilities inside the process. The startup fingerprint reports one. All paired and sampled drains used 100,000 warm-up and 5,000,000 measured records with four partitions, 1,024-byte values, no headers, async callbacks, single polls of 100 ms and zero fetch queue backoff. Verify clean benchmark health, no handicap or sabotage, and 5,100,000 stored and received with matching sums and sums of squares modulo 2⁶⁴, no strangers and no poll errors.

For two local arms, the harness's cohort axis rejects identical package plan hashes. Replay the unchanged ten run directories with `--vary control` and the same policy as described in the plan. Check the full recorded cohort against its build, compare each executable digest to the run fingerprint, and require distinct executable and source hashes between arms. Retain the original comparison errors. Published versus local and published versus published use the ordinary cohort axis.

The local archive under `dist-poll-cost/plan27/` contains the source tar files, cohort identities and plans, `sample-*/stacks.txt`, `suite/runs/` including each comparison and trial, and `checked.json` with run paths and SHA-256 digests. Its `analyze.py` computes exclusive frame counts from the raw call trees. Instrumented profiles contribute no pair measurements.
