# UKMesh release qualification, 4 December 2026

**Hold production deployment.** The existing retained datasets were tested on the isolated DEV VM. Each row identifies the product revision and the workload it supports. The most recent integrated candidate was [0cae46f1](https://github.com/gadgethd/ukmesh/commit/0cae46f10d26818bddcbdb8ed345fdcf597671c4). Its [main CI](https://github.com/gadgethd/ukmesh/actions/runs/47337464650), [mobile browser suite](https://github.com/gadgethd/ukmesh/actions/runs/47337603447) and [companion suite](https://github.com/gadgethd/ukmesh/actions/runs/47337598331) passed.

## Packet delivery and latency

| Profile and revision | Observed result |
| --- | --- |
| Independent 1× live socket, 30e3b271 | All 72,000 MQTT QoS 1 publishes were acknowledged in 2,400 s. The scoped socket and both public frame formats received every identity once and in order, including across two forced reconnects. Packet, path, fact and public ledger counts all matched. All 14 resource checks passed. |
| Full mixed 1×, 5abe71ab | All three sockets received 72,000 packets each. Both public subscribers also received 160 auxiliary observations. All 3,840 timed HTTP requests succeeded. The run passed its resource checks. The broader release report recorded ingest row-lock timeouts and an enrollment assertion failure. |
| Independent 10× live socket, 0cae46f1 | The 10.30 GiB disk threshold stopped the run after 54,000 of 72,000 planned acknowledgements. At the last live checkpoint each of the three subscribers had received 53,919, with zero reported socket errors. Both scheduled reconnect checkpoints had been reached. A detached database check found all 54,000 acknowledged identities in all four persistence tables, with zero mismatches. |
| Full mixed 10×, 0cae46f1 | Temporary disk use reached the VM's stop threshold after 48,000 acknowledgements. Of 3,840 scheduled HTTP requests, 2,560 had completed at the last checkpoint. Two enrollment bursts passed. At the last checkpoint, feed, history and links p95 were 1,255 ms, 1,114 ms and 1,041 ms respectively. After the stop, each socket replayed all 48,000 acknowledged identities once and in order. The remaining 24,000 scheduled publishes were never exercised. |
| Strict paired 10× reads, 0cae46f1 | All six paired windows and 48 comparisons passed over 95,040 HTTP samples. Worst individual trial p95 for the first map page was 104.18 ms (baseline 204.41 ms). For the next page it was 152.90 ms (baseline 267.50 ms). |
| Strict paired 1× reads, 30e3b271 | One warm concurrency-eight map-page trial reached 147.83 ms against a 100 ms limit. The other candidate trials measured 63.46 and 50.17 ms. |

## Correctness and operator usability

- Existing subscribers stayed connected while manual and self-service accounts were added. Both paths accept a bare username, reject a collision with “Invalid username” and generate a unique 24-character password. Rotating a password disconnected only that account. The broker, reloader and API kept their process identities. [Broker continuity tests](https://github.com/gadgethd/ukmesh/pull/454)
- The enrollment page now handles an account returning to configuring while its first credential claim is in flight. The browser waits for readiness and retries the claim. Reload clears the displayed credential. [Enrollment browser regression](https://github.com/gadgethd/ukmesh/pull/462)
- UI tests covered keyboard navigation, narrow screens, enlarged text and automated accessibility checks on 17 public route entries across Chromium, Firefox and WebKit. One WebKit run clipped the last feed row. The retry and 210 targeted repetitions passed. Its cause remains open and CI now records the viewport geometry on failure. [UI fixes](https://github.com/gadgethd/ukmesh/pull/446) · [WebKit diagnostics](https://github.com/gadgethd/ukmesh/pull/456)
- The identity worker now stages assessments before acquiring the final visibility lock. During a 503-batch DEV run, 22 ingest acquisitions took at most 9 ms. The final exclusive lock held for 22 ms. The regression also checks rollback when the source generation changes. [Visibility lock tests](https://github.com/gadgethd/ukmesh/pull/464)

## Remaining release checks

1. Resolve the 10× region worker's 550,000-packet capacity failure. It must publish a complete, current public snapshot. Any partitioned implementation must preserve the existing packet order, privacy filters and atomic publication across invalidations. The follow-up now rejects this scope in 5.38 s, down from 96–150 s of discarded work. On the under-cap 1× fixture the guard took 0.83 s and used no temporary blocks. Publication at 10× still needs qualification. [Capacity guard](https://github.com/gadgethd/ukmesh/pull/465)
2. Fix chart freshness under concurrent use. Four periodic refreshes exceeded 60 s. A cold write committed 876,262 facts in 171.27 s but briefly pushed free disk below the 10 GiB reserve. Recheck cold startup, periodic refresh and paired operations on the same revision. [Cold query regression](https://github.com/gadgethd/ukmesh/pull/457)
3. Attribute the runtime pool acquisition timeouts under concurrent work. Repeat the 2,400-second mixed test on the corrected candidate and reconcile all 72,000 identities per subscriber. Preserve the configured resource gates and record every incomplete run.
4. Rehearse restore and rollback on the operator workstation with the signed production backup and previous digests for all 13 deployed images, including CoreScope, Beacon Server and Beacon Web. Reconcile legacy broker grants privately and complete a physical-radio enrollment before opening self-service.

Follow the [production verification procedure](../production-verification.md) for current commands, release evidence and CI coverage.
