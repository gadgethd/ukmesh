# UKMesh release qualification, 6 December 2026

The production delivery gate requires one 40-minute mixed run with 72,000 distinct, in-order packet identities on both public WebSocket formats. It includes forced reconnects, a scoped socket, 160 auxiliary observations per public format and 3,840 HTTP requests across 480 eight-request bursts. The publisher uses MQTT QoS 1 at 30 packets per second. The native evaluator verifies broker acknowledgements, packet identities, drain, latency, service health and resource limits together.

## Completed retained 10× mixed run

The merged revision `d2364d3a` ran on a fresh copy of the retained cohort of about 2.18 million existing observations. Publication, delivery, drain and database reconciliation passed in one invocation. All 72,000 QoS 1 acknowledgements arrived in 2,400.162 seconds. The broker's drop counter stayed at zero. The drain completed in 12.589 seconds.

| Public format | Packets received | Missing | Duplicates | Out of order | Unexpected closes | Forced reconnects recovered | Auxiliary receipts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Legacy | 72,000 | 0 | 0 | 0 | 0 | 1 | 160 of 160 |
| Columns-v1 | 72,000 | 0 | 0 | 0 | 0 | 1 | 160 of 160 |

The scoped socket also received all 72,000 packets in order. The independent identity check found zero differences in the four durable stores. The packet and journal deltas each included 72,160 rows. Path and fact deltas each included 72,000 rows.

All three enrollment bursts passed while packet traffic continued. Across the bursts, the broker, API and reloader retained their original process identities. The three bursts each created three accounts, exercised both manual and self-service duplicate-name rejection, and verified distinct generated 24-character passwords with one-time disclosure.

All 3,840 scheduled HTTP requests completed. The full mixed-run p95 budget was 1,000 ms. Search, packet detail, observer map, history, links and recent feed exceeded it. The regular map measured 923 ms. The background charts request group measured 4,003 ms p95 with one timeout. The recent feed measured 1,505 ms scheduled p95 and 1,404 ms from HTTP start to completion. At the origin, PostgreSQL's recent-packet p95 was about 860 ms and overall transactional connection acquisition was about 4.5 ms. The origin figures are histogram estimates.

The resource sampler covered 2,461 seconds. Peak runtime working memory was 2,460 MiB, minimum available disk was 13.21 GiB and peak steady swap growth was 122.91 MiB. Combined swap-in and swap-out exceeded 1 MiB/s for 88 seconds in the longest continuous interval. Sustained swap traffic failed the resource gate. The other resource checks passed, including container health and identity, database durability, connection reserve and deadlocks.

The post-run work smoke check also failed because the path-learning worker produced no fresh calibration. The database log identified network discovery as the query rejected by TimescaleDB's SkipScan planner. The fix groups eligible rows by network while preserving the existing privacy predicate, ordering and bound. These three findings keep the release on hold. [Path-learning query fix](https://github.com/gadgethd/ukmesh/pull/498), [TimescaleDB planner issue](https://github.com/timescale/timescaledb/issues/10758)

The clone's database copies and SQLite snapshot were complete when the scheduling step encountered four older DEV sample databases still parked after an earlier interruption. Canonical recovery restored those four samples and verified their contents and maintenance schedules. It then verified the same 10× copy against the selected retained source and completed scheduling before publication.

## Interrupted mixed runs

| Source | Broker ACKs | Legacy | Columns-v1 | Scoped | Stop reason |
| --- | ---: | ---: | ---: | ---: | --- |
| `6701881d` | 58,000 | 57,988 | 57,988 | 57,988 | The host exceeded the 128 MiB steady swap allowance after 2,028 seconds. |
| `7cd6d42c` | 36,000 | 35,989 | 35,989 | 35,989 | The host exceeded the steady swap allowance after 1,287 seconds. |
| `7cd6d42c` with no swap in the qualification process group | 56,000 | 55,346 | 55,346 | 55,346 | Whole-host steady swap reached 128.8 MiB and failed the sustained swap traffic check. The guard stopped the run after 1,903 seconds. |

Each socket had zero duplicates, sequence errors and unexpected closes at its last checkpoint. The first and third runs reached both scheduled public reconnects. The second stopped after the legacy reconnect and before the columns-v1 reconnect. Separate read-only audits matched every acknowledged identity in each of the four packet and receipt tables for all three runs. Each run returned to the original stores and verified the original 44-service inventory.

The second run's enrollment observer initially lacked its script in the temporary test directory. Two real credential bursts passed after restoring that script during the same invocation. The first began at 12,000 acknowledgements. The transport run stopped before the third burst. The original native recovery report also failed its exact-image check because it reused a maintenance receipt from a previous candidate. A subsequent maintenance run recorded a passing receipt on the exact `7cd6d42c` image.

The third run passed all 15 native recovery checks after the exact-image maintenance rehearsal. Its access, smoke, source parity and 240 paired operations checks passed. It completed six matched 10× read windows, with the cross-scale result awaiting the 1× windows. Two credential bursts passed before the soak guard stopped the run. The timed delivery, resource and full release gates remain open.

The independent DEV restore rehearsal passed across all four stores. It verified 152 UKMesh, 36 owner and 55 Beacon PostgreSQL tables, and 27 CoreScope SQLite tables with an SQLite integrity check. The rehearsal used isolated restore targets.

The detached chart comparison matched all 17 fields for 55,997 facts across 769 intervals. The stored coverage was about eight days, below the audit's broader retained-history minimum. The 10× template stayed intact when the disposable copy was retired.

## Changes exercised in DEV

- Network-wide WebSocket clients can resume from an acknowledged packet cursor in both formats. The server replays the journal after that cursor without rebuilding the initial map. Clients can still request a fresh snapshot, and the first-party client does so when its saved cursor has expired. [Public socket resume](https://github.com/gadgethd/ukmesh/pull/488)
- The qualification controller reuses the validated fixture lease descriptor for the timed workload. A browser regression covers the configuring-to-claimable enrollment transition. [Fixture lease](https://github.com/gadgethd/ukmesh/pull/489)
- The Docker recovery observer reads the local Engine event stream directly. The live comparison matched five events and their exit codes in order. [Docker event observer](https://github.com/gadgethd/ukmesh/pull/490)
- The public packet SQL checks an empty privacy rematerialization queue once per statement. The PostgreSQL regression confirms that pending, processing and failed queue rows still close affected packet reads. On the detached 10× copy, six trials per revision returned the same 200 rows in order. Median database time was 86.25 ms before the change and 83.30 ms after it. The correlated queue check ran once before the change and zero times after it. [Privacy queue read](https://github.com/gadgethd/ukmesh/pull/491)
- During restoration, the DEV alert receiver reported one unresolved dead letter. The supported redrive delivered it to the configured local test sink and retained the original record and its resolution. The DEV startup fix limits bootstrap to one accepted probe and leaves the readiness check in force. [Alert bootstrap](https://github.com/gadgethd/ukmesh/pull/492)
- The restore drill waits for both local MQTT listeners before requiring an authenticated QoS 1 round trip on each. Its disposable Docker test also verifies explicit authentication rejection on both transports. [Restore probe](https://github.com/gadgethd/ukmesh/pull/493)
- In the third run's 24,000-acknowledgement window, recent packets measured about 868 ms p95 at the origin and 1,744 ms p95 in the scheduled client. The origin value is an estimate from histogram buckets. More detailed route and database metrics now let the next run isolate where that time accrues. [Public read timing](https://github.com/gadgethd/ukmesh/pull/494)
- The new DEV sampler uses live container membership, health and kernel limits for every sample. It refreshes full Docker metadata periodically and records configuration changes in the event stream. Twelve live comparisons across 38 services matched the prior inspection fields. Median sampling fell from 318 to 258 ms. Sample and companion services use ten-second steady health checks. CoreScope uses its readiness endpoint, and its browser and projection checks still exercise the stats route. [Docker probe load](https://github.com/gadgethd/ukmesh/pull/495)
- The sample follow-up exposed a Beacon readiness issue. The worker had reconnected to the broker, then reported database timeouts during packet processing. The startup check classified those events as connection failures and blocked the guarded store transition. Replaying the same six DEV journal events reproduced the refusal on the old code and passed the reconnect check on the fix. The regression also covers real subscription failures, lost connections, dropped-message reports and fatal events. [Beacon reconnect readiness](https://github.com/gadgethd/ukmesh/pull/496)

## Reading the next qualification

Use the canonical fixture controller and a private run directory. Verify the clone's manifest and the exact runtime image before starting traffic. Read the publication, delivery, reconciliation and resource receipts for the same invocation, then verify the original stores, images, broker and services after restoration. Sample counts from an interrupted run can help locate a fault. Only the completed delivery receipt establishes the live packet totals. Use the production-profile report for the release decision. [Verification guide](../production-verification.md)

During the third run's restoration, the original store refs matched while two stateless exporters retained Docker OOM flags. The canonical `scripts/dev-all.sh restart` action recreated the two exporters and let the inventory transition complete. Before repeating that action, identify the failing service and check that it has no data store to change. Retain the interrupted soak and restoration receipts.

The follow-up sample returned to the original checkout, stores, images, dependency tree, replay and LAN. The same inventory check passed for all 44 services. The guarded sample start also exposed a local alert backlog. Redrive delivered the single unresolved receipt to the existing DEV test sink and preserved the original bytes and audit history.

## Production operator checks

The signed restore and rollback rehearsal belongs on the operator workstation and must cover the previous immutable digests of all 13 deployed services. The isolated DEV VM cannot verify those receipts, the production legacy broker access inventory or a physical radio enrollment. CoreScope's own development-branch CI is blocked by GitHub Actions being disabled for the repository. The UKMesh companion workflow's verification of its pinned CoreScope revision remains available as separate evidence.
