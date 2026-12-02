# UKMesh production readiness audit

## Retained production qualification on 2 December

**Hold production promotion for `bcc34b4ecfdd`.** All 16 hosted UKMesh checks passed. The mixed rehearsal stopped at 29 minutes and 11 seconds when whole-host swap grew by 155.8 MiB against the 128 MiB limit. The run stopped during publication. It produced no final delivery or reconciliation receipt for this commit. The controller restored and verified all 44 original DEV services. [Integrated release PR](https://github.com/gadgethd/ukmesh/pull/342)

| Check on this revision | Measured outcome |
| --- | --- |
| Retained 10× lookups | All three baseline/candidate pairs completed. Across 12 candidate modes, the highest first-map p95 was 125.27 ms (350 ms budget), the next-page maximum was 67.19 ms (250 ms), and the slowest remaining case reached 124.31 ms (250 ms). |
| Retained 1× lookups | The first batch stopped on warm node history at 101.74 ms p95 for eight readers. In the independent repeat the first candidate window passed. The next candidate window stopped on a map continuation page at 149.10 ms p95 for eight readers. Each limit was 100 ms. The next two trials of that continuation page measured 46.06 and 42.24 ms. |
| Public feed | Ten alternating measurements returned identical ordered rows. Median database time fell from 138.95 ms to 120.07 ms. |
| Resource guard | Eleven of 14 checks passed. Duration, swap growth and swap churn failed. No container restarted. The minimum free disk space was 10.69 GiB. |
| Public chart and summary | Two policy-current chart snapshots were prepared and read back before traffic. The UKMesh snapshot took 153 seconds including 125 seconds waiting for the database lock. During the mixed run the public longest-hop query reached its database deadline and eight background chart refresh attempts exceeded their time budget. |
| Browser coverage | Hosted mobile Chromium and Firefox/WebKit passed on the same frontend tree. Checks cover the mobile navigation, map controls, feed, owner scope and basemap recovery. |

On the retained database, regional charts were the costliest measured chart query, averaging 26.38 seconds across 50 completed executions. The cumulative statistics span multiple rehearsals. The public longest-hop lookup averaged 16.93 seconds across five completed executions. The follow-up changes add an index for that lookup and back off failed refreshes when a complete same-policy chart is available. [Longest-hop index](https://github.com/gadgethd/ukmesh/pull/403) · [Chart refresh retries](https://github.com/gadgethd/ukmesh/pull/404)

Ingest also logged 21 timeouts acquiring a database connection for historic path evidence. The ingest configuration defaults to two runtime connections. A follow-up limits these background lookups to one connection and drains accepted hints on shutdown. [Ingest pool fix](https://github.com/gadgethd/ukmesh/pull/405)

In a separate read-only comparison on the retained 10× fixture, region chart SQL fell from 19.54 to 9.82 seconds, path hash aggregation from 707 to 399 ms, and multibyte fact aggregation from 1.60 to 1.39 seconds. These are median database execution times across two samples per version. Each of the 12 measured queries returned matching chart section values. [Chart query changes and measurements](https://github.com/gadgethd/ukmesh/pull/406)

The release workflow now has a PR to test all three companion source pins. A real Beacon Web test still expected the region client to receive only the region ID. The fix verifies that the route also passes its cancellation signal. Beacon Web merged the fix after its hosted build passed. The three companion jobs subsequently passed on the updated parent PR. [Parent source checks](https://github.com/gadgethd/ukmesh/pull/407) · [Beacon Web regression](https://github.com/gadgethd/beacon-web/pull/2)

The most recent complete packet-delivery proof belongs to the earlier revision below. CoreScope still needs hosted CI and the production rollback still requires the signed workstation restore. [Mobile Chromium](https://github.com/gadgethd/ukmesh/actions/runs/46871529642/job/143426671269) · [Firefox and WebKit](https://github.com/gadgethd/ukmesh/actions/runs/46871529642/job/143426670473) · [CoreScope CI](https://github.com/gadgethd/CoreScope/pull/10)

## Previous integrated candidate on 2 December

**Hold production promotion.** The 40-minute rehearsal on commit `beeb2b95d9a4` met the public WebSocket delivery requirement. Charts failed during the same workload, and scheduled foreground response times exceeded the one-second limit. The operator’s signed production restore and rollback rehearsal is still outstanding. [Integrated release PR](https://github.com/gadgethd/ukmesh/pull/342)

| Retained DEV check | Result |
| --- | --- |
| Public WebSocket | Each of three clients received 72,000 of 72,000 packets in order, with zero gaps or duplicates. Both unfiltered formats recovered all 160 eligible auxiliary events across a deliberate disconnect. Drain took 11.77 seconds and the broker drop counter did not increase. |
| Independent reconciliation | The verifier matched 72,160 packet rows, 72,160 ledger rows, 72,000 paths and 72,000 facts with zero mismatches. |
| Mixed HTTP | All 3,800 foreground reads returned HTTP 200. Of 40 background chart reads, 16 timed out and eight returned HTTP 500. All 16 reads after the first successful chart refresh returned HTTP 200. Scheduled foreground p95 ranged from 6.16 to 6.78 seconds. |
| Standalone lookups | All three matched pairs passed at both scales. The highest candidate first-map-page p95 was 87.54 ms at 1× and 279.82 ms at 10×. The corresponding limits were 100 and 350 ms. The worst 10× next-page p95 was 60.22 ms against 250 ms. In the independent 1× repeat, the first warm eight-reader trial reached 106.28 ms on the map and 114.90 ms on node history. The qualifier correctly failed the repeat. |
| Host and services | All 14 resource checks and all 23 companion commit checks passed. Four of 38 steady-state service log checks failed. The controller restored and verified all 44 original DEV services. |

The mobile Chromium checks covered the homepage and map controls. The public feed also ran in Firefox and WebKit, and the browser suite exercised basemap fallback and recovery. The hosted jobs checked out the same frontend tree as this candidate. [Mobile Chromium](https://github.com/gadgethd/ukmesh/actions/runs/46833651718/job/143296636754) · [Firefox and WebKit](https://github.com/gadgethd/ukmesh/actions/runs/46833651718/job/143296637161)

The next qualification covers snapshot generation, pre-traffic chart publication, longest-hop visibility and feed enrichment against the same retained dataset. CoreScope also needs a hosted result on its development branch. The production backup, verification identity and prior production image digests remain on the operator’s workstation. [Chart generation](https://github.com/gadgethd/ukmesh/pull/396) · [Longest-hop visibility](https://github.com/gadgethd/ukmesh/pull/397) · [Chart preparation](https://github.com/gadgethd/ukmesh/pull/398) · [Public feed](https://github.com/gadgethd/ukmesh/pull/399) · [CoreScope CI](https://github.com/gadgethd/CoreScope/pull/10)

## Production decision on 1 December

**Hold production promotion.** Three public socket clients each received all 72,000 packets in publication order. The mixed HTTP workload, regional snapshot deadlines and the DEV disk reserve still failed. CoreScope hosted CI and the signed workstation recovery rehearsal remain open. [Integration PR](https://github.com/gadgethd/ukmesh/pull/342) · [CoreScope PR](https://github.com/gadgethd/CoreScope/pull/10)

### Retained qualification on `b72a9756d587`

| Check | Measured result |
| --- | --- |
| Public WebSocket | The scoped client, unfiltered legacy client and unfiltered columns client each received 72,000 of 72,000 packets, in order, with zero duplicates. Both unfiltered clients also received all 160 expected auxiliary observations across their deliberate reconnects. The broker drop counter stayed constant and the drain took 10.91 seconds. A separate comparison of source and journal order matched all 72,000 positions. [Ingest ordering fix](https://github.com/gadgethd/ukmesh/pull/371) |
| Stored observations | After restoring the original DEV services, an independent read-only query reconciled all 72,120 expected hashes in 10.64 seconds, with zero mismatches. It found 72,160 packets and ledger entries each and 72,000 paths and facts each. The native final reconciliation receipt was missing after the disk cutoff. [Large-workset audit](https://github.com/gadgethd/ukmesh/pull/375) |
| Mixed HTTP | All 3,840 scheduled reads ran. All eight foreground routes saw an upstream connection failure in burst 320 and returned HTTP 502. Feed and links measured 1,203.3 ms and 1,008.2 ms p95 against 1,000 ms. Map and history measured 788.7 ms and 972.4 ms. The server remained healthy in the nearest resource samples. The exact socket error was unavailable. [Burst diagnostics](https://github.com/gadgethd/ukmesh/pull/373) · [Feed query](https://github.com/gadgethd/ukmesh/pull/374) |
| Host and workers | Across 302 recorded resource samples, no container was reported unhealthy. Peak swap growth after warmup was 85.3 MiB. The regional worker logged three scoped-packet deadlines during the run window. After publication and drain, the fixture controller measured 9.999 GiB free against the 10 GiB reserve and stopped the run. The full native resource and log verdicts were unavailable. DEV restored and verified all 44 original services, their data targets, images, replay and LAN. [Broker health-check fix](https://github.com/gadgethd/ukmesh/pull/372) |

A separate mobile documentation regression appeared in hosted CI. Two Lighthouse trials attributed a 0.404 layout shift to the footer as the article loaded. After reserving the first viewport for the document, the two hosted mobile jobs measured 0.031 and 0.000 against the 0.1 budget. [Documentation repair](https://github.com/gadgethd/ukmesh/pull/376)

### Retained qualification on `7d71edb0279c`

| Check | Measured result |
| --- | --- |
| Public delivery | Each of three clients received all 72,000 expected packets across 40 minutes. Each unfiltered client also recovered all 160 expected auxiliary observations across its deliberate reconnect. No packets were missing or duplicated, no client closed unexpectedly, and the broker drop counter stayed constant. The drain took 16.98 seconds. |
| Ordering | Each client saw 20 positions out of order. Three observations from one MQTT topic committed after 17 successors during PostgreSQL statement timeouts. A separate comparison of publication order and the durable journal found the same displacement. The ingest fix retains the interrupted batch at the front of the writer. [Ingest ordering PR](https://github.com/gadgethd/ukmesh/pull/371) |
| Stored observations | The native independent hash audit exceeded its 30-second deadline. A separate read-only run took 37.0 seconds and reconciled all 72,120 expected hashes. There were 72,160 packet observations, 72,160 ledger entries, 72,000 facts and 72,000 paths, with zero mismatches. |
| Mixed HTTP | Eight of 3,840 scheduled requests failed, one on each foreground route. Feed p95 was 1,156.7 ms against 1,000 ms. Map p95 was 706.7 ms and history p95 was 846.0 ms. |
| Host and workers | After reapplying the declared DEV memory and swap limits, the effective limit, swap churn, headroom and container restart checks passed. The broker health check failed in three samples and the region worker logged two scoped-packet deadlines. Twelve healthy probes per implementation measured medians of 719 ms with Python and 4 ms with BusyBox. Both probes rejected an unhealthy response. [Broker health-check PR](https://github.com/gadgethd/ukmesh/pull/372) |

The 1× standalone attempt hit the 10 GiB free-disk reserve during fixture preparation while a disposable integration database was active. The 10× standalone attempt also stopped at the disk reserve, with 9.92 GiB free. Neither attempt produced a complete latency result. DEV restored and verified the original 44-service inventory after the mixed run and the interrupted 1× attempt.

### Retained qualification on `599a707d4821`

| Check | Measured result |
| --- | --- |
| Public socket | At 30 ACKs per second for 40 minutes, the scoped and unfiltered legacy clients received all 72,000 expected packets in order. The legacy client also received all 160 auxiliary observations. The unfiltered columns-v1 qualification client received 48,000 packets and 108 auxiliary observations. Its deliberate reconnect reached the server, then a database connection timeout during initial state closed the new socket before replay attached. It recorded one unexpected close. The broker drop counter stayed constant. |
| Storage | The independent audit reconciled 72,120 distinct hashes with zero mismatches. Packet and ledger counts each reached 72,160. The expected 72,000 paths and facts were present. |
| Mixed HTTP | All 3,840 scheduled requests completed without an HTTP error. The recent-packets feed reached 1,108.1 ms p95 against the 1,000 ms limit. Map and history measured 598.6 and 906.3 ms p95. |
| Standalone reads | The completed 1× candidate trials covered 2,040 first-page requests. The slowest trials in the two candidate windows measured 72.5 and 71.7 ms p95. A separate eight-reader history trial reached 137.1 ms p95 against 100 ms. |
| Host | Minimum free disk was 10.59 GiB and observed swap growth was 78.8 MiB. Swap churn exceeded the gate. Thirteen DEV containers reported unlimited kernel swap in all 350 samples despite matching Docker RAM and RAM-plus-swap settings. The broker reloader was unhealthy in five samples and one regional packet snapshot hit its deadline. All 44 original DEV services and data targets were verified after restoration. |

A separate 12-window history experiment compared 4 ms and 8 ms batching on the retained 1× fixture. The wider window reduced physical history queries under concurrency, but single-reader worst-trial history p95 increased from 22.4 to 42.5 ms. One candidate cold window exceeded the map and link targets. The existing window was retained.


### Retained qualification on `7f73ebcc30f0`

| Check | Result |
| --- | --- |
| Standalone 10× map | All six matched windows passed. Across 3,960 candidate first-page requests, the worst trial was 92.4 ms p95 against the accepted 350 ms. |
| Standalone 1× map | In the second candidate window, the eight-reader cold first-page trials measured 103.5, 46.4 and 42.2 ms p95. The 100 ms limit applies to each trial. The qualifier stopped at the first failing window. |
| Mixed 40-minute run | The fixture controller stopped the workload at the 10 GiB disk reserve. Its final publication progress entry was 58,000 of 72,000. Final client, HTTP and database receipts were unavailable. Packet loss for this run is unknown. DEV subsequently verified its original 44-service inventory, stores, images, replay and LAN. |
| Hosted UKMesh CI | All 16 checks passed on the candidate. |

### Previous 40-minute public-socket proof on `ef676d6d4cc8`

Each of three public clients received all 72,000 expected ACK packets with zero missing, duplicate or out-of-order deliveries. The ordinary legacy and browser column-format clients each recovered all 160 expected auxiliary observations across deliberate disconnects. The broker drop counter stayed constant. The drain finished in 13.17 seconds. [Public resume coverage](https://github.com/gadgethd/ukmesh/pull/344)

A separate, read-only verification on the same retained dataset found zero mismatches across 72,120 distinct expected hashes. It counted 72,160 packet observations and ledger entries each and 72,000 path and fact rows each. The native run exceeded its 128 MiB swap-growth limit during final verification, reaching 258.0 MiB. The final HTTP summary was unavailable. The region worker hit five scoped-packet deadlines. DEV restored and verified all 44 original services, their stores, images, replay and LAN. [Audit and early HTTP receipts](https://github.com/gadgethd/ukmesh/pull/361) · [Region cache and CPU scheduling](https://github.com/gadgethd/ukmesh/pull/362)

### Workstation release rehearsal

Run the isolated signed restore on a clean checkout of the final release revision using the operator's normal backup workstation. Verify the signed receipt against the separately pinned key and record the demonstrated recovery point and elapsed recovery time against 24 hours and four hours respectively. Rehearse the previous images against a disposable restored copy. Ten previous UKMesh image digests have signing evidence. The operator confirmed that CoreScope, Beacon Server and Beacon Web were all previously deployed. The prior deployed digest for each must come from the production inventory on the workstation. The deployment preflight verifies the enrolled workstation key fingerprint before using a restore receipt. Keep keys, backup contents and receipts on the workstation. [Verification fix](https://github.com/gadgethd/ukmesh/pull/364) · [Restore procedure](../runbook-backup-restore.md#isolated-restore-drill) · [Rollback rehearsal](../upgrade-2.0.md#rehearsal-order)

## Earlier production checks on 1 December

**Hold production promotion.** The durable journal delivered all 72,000 expected ACK packets to an observer-scoped public WebSocket in the 40-minute 10× run. The database reconciled every expected hash, and the drain took 13.4 seconds. That candidate recorded 22 failed HTTP reads and four CoreScope out-of-memory restarts. [Durable public packet delivery](https://github.com/gadgethd/ukmesh/pull/339)

The subsequent 40-minute qualification attempted to exercise all three public socket clients with the same 72,000-packet target. Its last publication progress message reported 66,000. The run stalled under sustained host I/O pressure and produced no final publication or client reconciliation receipt. The remaining 6,000 are the difference from the planned publication count. The number of missing socket deliveries is unknown. The collector recorded 277 samples over 37.8 minutes. From the first sample after the configured 120-second warmup, swap grew by 162.5 MiB against the 128 MiB limit. The full run failed qualification. [Integrated candidate](https://github.com/gadgethd/ukmesh/pull/342)

After sampling stopped, the kernel recorded memory-limit kills in several monitoring and health-check processes. The guarded recovery verified the original DEV stores, all 44 services, backend and worker images, replay and LAN. [Qualification lease cleanup](https://github.com/gadgethd/ukmesh/pull/356) · [Exporter health checks](https://github.com/gadgethd/ukmesh/pull/359)

The public health refresh ran the operator packet-history and path-width queries 42 times each during the stalled run. On a repeatable-read snapshot of the retained fixture, those queries took 335 ms and 407 ms and read 52,802 PostgreSQL blocks combined. The public timestamp query returned the same latest packet in 0.204 ms with four buffer hits and zero reads. The operator view retains the detailed diagnostics. [Public health query measurements](https://github.com/gadgethd/ukmesh/pull/358)

On integrated revision `ef676d6d`, the first 1× baseline and candidate windows passed. In the next candidate window, the warm eight-reader trial recorded 102.8 ms p95 on the first map page and 109.5 ms on name search against the 100 ms limit. This 1× qualification failed.

An independent three-minute 10× probe completed all 288 scheduled HTTP requests and delivered all 5,400 expected packets to each of the three sockets. Both unfiltered clients also received all 12 auxiliary observations across deliberate disconnects. The search, history and links routes reached 1.41–1.43 seconds p95 against the one-second mixed-load budget. That budget applies separately from the accepted 350 ms standalone 10× first map page. [Three-client checks](https://github.com/gadgethd/ukmesh/pull/344) · [Matched demand](https://github.com/gadgethd/ukmesh/pull/348)

The long run exposed repeated path graph loads at cache expiry and repeated region decoding under load. Development now prepares expired graph state separately from packet handling and reuses bounded region decode results across refreshes. These fixes still need a completed qualification on one integrated revision. [Path graph refresh](https://github.com/gadgethd/ukmesh/pull/352) · [Region decoding](https://github.com/gadgethd/ukmesh/pull/353)

The browser requests the column initial-state format. On the retained 10× dataset the legacy format exceeded its 16 MiB wire budget before it could deliver an initial state. The revised legacy encoder fits the newest viable map links around the complete node set, packet history, messages and cursor. During a three-minute 10× diagnostic, the observer-scoped socket, unfiltered browser socket and unfiltered legacy socket each received all 5,400 expected ACK packets in order. Both unfiltered clients resumed after deliberate transport breaks. All three recorded zero duplicates. [Public WebSocket initial frame](https://github.com/gadgethd/ukmesh/pull/343)

That same diagnostic completed 280 of 288 scheduled HTTP reads, all successfully. The history route reached 3.63 seconds p95 and swap grew by 291 MiB. Build and test processes also ran on the host during the diagnostic. The production profile requires all 3,840 scheduled reads in the full run, each foreground route at or below one second p95 and swap growth of at most 128 MiB. The standalone 10× first map page has the accepted 350 ms p95 budget. [Production qualification checks](https://github.com/gadgethd/ukmesh/pull/340)

A second integrated three-minute run used the release checker to interrupt both formats. Each unfiltered client received all 5,400 ACK packets and all 12 auxiliary packet observations expected from the synthetic adverts and channel traffic. The observer-scoped client received all 5,400 ACK packets. Drain took 3.08 seconds. All resource and companion checks passed. The mixed HTTP run issued 280 of 288 scheduled reads and the feed reached 2.23 seconds p95. The capacity and scheduling changes remain under qualification. [Unfiltered resume checks](https://github.com/gadgethd/ukmesh/pull/344) · [Read demand accounting](https://github.com/gadgethd/ukmesh/pull/348)

The retained resolver comparison checked all 240,089 eligible edges across 38,765 nodes with zero field mismatches. In consecutive cold processes, the bounded-fetch version used 236 MiB peak RSS versus 287 MiB for the original query. The corresponding load times were 2.38 and 1.91 seconds. [Resolver graph comparison](https://github.com/gadgethd/ukmesh/pull/346)

With independent resolver preparation, all three public socket clients received all 5,400 acknowledged packets in the next retained 10× diagnostic. Both unfiltered clients also received every one of the 12 eligible auxiliary observations across reconnects. All 288 reads completed successfully. The eight-request bursts still reached 1.43 seconds p95 for search and 1.42 seconds for history. Drain took 3.05 seconds. Swap grew by 8.2 MiB and all resource checks passed. The resolver recorded zero path timeouts. The region worker exceeded its 180-second rebuild deadline once. [Resolver preparation](https://github.com/gadgethd/ukmesh/pull/347) · [Region refresh](https://github.com/gadgethd/ukmesh/pull/349)

The CoreScope retained-history change passed the full server and ingestor Go test suites locally. In an isolated 512 MiB container, a cold start against 730,645 retained transmissions reached readiness in 2.31 seconds with a sampled 271.7 MiB peak. All 21 packet reads and the three Audio Lab bucket comparisons passed. The upstream PR still needs hosted CI. [CoreScope retained-history fix](https://github.com/gadgethd/CoreScope/pull/10)

The last published UKMesh release supplies ten image digests with matching signing evidence. The current inventory adds CoreScope, Beacon Server and Beacon Web. The rollback rehearsal requires the actual previous deployment inventory and a fresh restore receipt signed on the operator's backup machine. [Previous release evidence](https://github.com/gadgethd/ukmesh/actions/runs/42042330112) · [Backup and restore runbook](../runbook-backup-restore.md)

## November measurements before the durable journal

**Hold production promotion.** The final 40-minute 10× run acknowledged all
72,000 MQTT publications. At the end of the 120-second post-publication
drain, the public WebSocket had received
13,166 distinct packets, with 58,834 missing and zero duplicates.
After intake settled, 49,554 of 72,120 expected hashes had incorrect
database counts. The revised 1× map pages met their 100 ms p95 budget in all
15 completed eight-reader trials. On the expanded 10× fixture, first-page
p95 reached 337.6 ms against the 250 ms budget. Next-page and regional map
reads stayed within budget in those trials. [Final 40-minute measurements](#final-40-minute-result-with-the-revised-link-worker)

The earlier 40-minute run on `9bfcdad259f9` acknowledged all 72,000 MQTT
packets. The public WebSocket received 29,044 distinct packets by the
120-second drain deadline, with 42,956 missing and zero duplicates. A
subsequent database audit found incorrect counts for 35,007 of 72,120
expected hashes. The November 28 run delivered 21,357 frames and found
41,782 hashes with incorrect database counts. CoreScope's web service
restarted under its 512 MiB limit in both runs.

The initial audit baseline is the remote `ukmesh-dev` tip. The supplied checkout was at `97b613e`. The source comparison uses remote `main` at `e7c0c3c`. The deployed revision, database layout, traffic and available maintenance window still need to be obtained from the deployment inventory. [Candidate](https://github.com/gadgethd/ukmesh/commit/9dac76fd22dae725489120a2fa16b7634854bfd8) · [Main comparison](https://github.com/gadgethd/ukmesh/commit/e7c0c3cb5382f4021ee7604eb8366c6fc0586f28)

## Integrated candidate

UKMesh revision `2ee6d8ec5a7e` combines the 21 component fix branches and pins CoreScope and Beacon. The nine focused backend tests and TypeScript build passed locally. A linked-dependency build caught a renderer size regression in the MapLibre source transform. After resolving the transform’s cache path, the website shipped 223.4 KiB of compressed renderer JavaScript against its 225 KiB limit, 841.0 KiB across the site against 850 KiB, and 102.3 KiB on the home route against 105 KiB. The separate app build also passed its budgets at 792.6 KiB of compressed JavaScript overall and 221.7 KiB for the renderer. [Combined review](https://github.com/gadgethd/ukmesh/pull/319) · [MapLibre fix](https://github.com/gadgethd/ukmesh/pull/301)

All eight hosted CI jobs and the mobile verification passed on the combined source. The original DEV source and stores passed the final 44-service inventory check. Replay and LAN access were running after restoration. Cleanup of rebuildable caches and temporary dependencies left approximately 12.5 GiB available on the host. [Combined CI](https://github.com/gadgethd/ukmesh/actions/runs/46175890656) · [Mobile verification](https://github.com/gadgethd/ukmesh/actions/runs/46175890575)

## Fixes submitted for review

| Area | Review and verification |
| --- | --- |
| Deployment and recovery | [#297](https://github.com/gadgethd/ukmesh/pull/297) exercises a failed worker and a failed rollback. [#300](https://github.com/gadgethd/ukmesh/pull/300) binds restoration to the source snapshot and the proposed candidate. [#303](https://github.com/gadgethd/ukmesh/pull/303) exercises both owner database layouts through migration and a runtime session lifecycle. |
| Database availability | [#304](https://github.com/gadgethd/ukmesh/pull/304) preserves the migration ledger, stages index creation for ordinary PostgreSQL and TimescaleDB, and removes an advisory-lock wait that could prevent a concurrent index build from finishing. Hosted Backend and Workers passed. |
| Web and database reads | [#298](https://github.com/gadgethd/ukmesh/pull/298) fixes RF totals at the end of a result set. [#299](https://github.com/gadgethd/ukmesh/pull/299) removes redundant tagger reads and keeps the authorization check on each attempt. [#302](https://github.com/gadgethd/ukmesh/pull/302) restores repeater geolocation and defers the full inventory until it is needed. |
| Packet lookups under load | [#312](https://github.com/gadgethd/ukmesh/pull/312) shares the filtered packet observations across the representative and all hearings in one SQL statement. Real PostgreSQL coverage includes canonical receiver aliases, chronological order, private records and a changed visibility generation. |
| MQTT quarantine and diagnostics | [#315](https://github.com/gadgethd/ukmesh/pull/315) waits for the rejection receipt before acknowledging a deterministic packet write failure. It also removes payload excerpts, advert names and packet or observer identifiers from processor diagnostics. The PostgreSQL regression exercises a failed receipt write and redelivery. |
| Integration | [#301](https://github.com/gadgethd/ukmesh/pull/301) reconciles main's forecast and map worker updates. The reconciled website used 102.2 of its 105 KiB home-route JavaScript budget and 840.6 of its 850 KiB whole-site budget. |
| Companion releases | [#305](https://github.com/gadgethd/ukmesh/pull/305) extends the release inventory to 13 images. [#309](https://github.com/gadgethd/ukmesh/pull/309) stages the restricted CoreScope and Beacon origins. [CoreScope #3](https://github.com/gadgethd/CoreScope/pull/3) and [#4](https://github.com/gadgethd/CoreScope/pull/4) fix stale filters and replace the 50,000-packet initial read with a 200-row first page. [Beacon #2](https://github.com/gadgethd/beacon-server/pull/2) supplies the public listener required by the overlay. |
| Companion recovery | [#307](https://github.com/gadgethd/ukmesh/pull/307) captures the two Health Check state documents and verifies their contents after restore. [#310](https://github.com/gadgethd/ukmesh/pull/310) covers CoreScope's SQLite projection and cursors, plus Beacon's native and public databases in separate and consolidated layouts. |
| Qualification reliability | [#306](https://github.com/gadgethd/ukmesh/pull/306) preserves outgoing deliveries across an archive bridge restart while clearing its unused remote session. [#308](https://github.com/gadgethd/ukmesh/pull/308) bounds Beacon readiness history and preserves the first read-window failure. [#311](https://github.com/gadgethd/ukmesh/pull/311) separates Docker startup from edge readiness timing, closes an audit connection before database teardown, and waits for the alert worker to publish dead-letter metrics. |

CI for the Beacon listener flagged Gorilla WebSocket v1.5.3. Beacon #2 pins the fixed revision and passed hosted CI, including the Go vulnerability check. [CoreScope #7](https://github.com/gadgethd/CoreScope/pull/7) updates both native module graphs and [UKMesh #317](https://github.com/gadgethd/ukmesh/pull/317) updates the vendored HopReach release source. HopReach’s full test suite passed on its release toolchain, Go 1.25.7. Go 1.27 rejected the existing WebGPU archive’s LLVM bitcode during a separate forward-compatibility test. Verify the release images on their selected toolchains. [Go vulnerability record](https://pkg.go.dev/vuln/GO-2026-6278)

The protected host evidence stays on DEV. This review contains aggregate results.
The Beacon listener passed its native source and projection permission tests on generated PostgreSQL fixtures. Review the companion implementations before selecting their release commits.
Review the recovery changes together so the final restore drill includes the
owner-role and companion checks. A signed restoration of the retained operating
backup and a timed rollback with the deployed previous images still require the
release operator.

## Map and live delivery follow-up on 30 November

The public feed resumes live delivery after a reconnect. Clients refresh the
HTTP snapshot to recover their current view. The delivery check counts logical
packets on the public socket, including packets carried in a bundle.

| Isolated check on a disposable copy of the retained 1× fixture | Result |
| --- | --- |
| Ordered durable ingest at 30 QoS 1 packets per second | All 1,800 broker acknowledgements, commits, ledger entries and distinct WebSocket receipts accounted for. Zero duplicate receipts and zero broker drop increments. Drain took 0.20 seconds. |
| First map page, eight readers | Mean query and row transfer fell from 24.36 and 30.26 ms in the two control windows to 22.08 and 21.89 ms with indexed singleton reads. Candidate HTTP p95 exceeded 100 ms in one of six trials, at 105.2 ms. |
| Next map page, eight readers | Mean query and row transfer fell from 22.14 and 29.26 ms to 16.27 and 19.49 ms. Candidate HTTP p95 ranged from 45.6 to 65.1 ms across six trials. |
| Map response parity on disposable PostgreSQL | All six integration tests passed, including 168 field, scope and page combinations compared with both the canonical view and the sealed source baseline. |

Removing the map admission window raised p95 above 137 ms in every trial and
issued 1,218 queries. The candidate keeps request grouping. The ingest change
permits a following same-topic ACK packet to enter a database batch after its
predecessor has submitted its write. Commit effects and wire acknowledgements
remain ordered within the topic. The qualification client now counts duplicate
receipts, and the services expose aggregate counts at Redis publication and
socket write completion. [Metrics and qualification #327](https://github.com/gadgethd/ukmesh/pull/327) · [Ordered intake #328](https://github.com/gadgethd/ukmesh/pull/328) · [Indexed map pages #329](https://github.com/gadgethd/ukmesh/pull/329)

The repeater index lets the server choose its first-page timestamp. Previously each
arrival chose its timestamp before the eight-millisecond grouping window, splitting
equivalent requests across millisecond boundaries. The follow-up chooses the
timestamp when the query starts. A regression sends staggered first-page
arrivals alongside an explicit timestamp, then checks SQL, page metadata,
response headers and both per-request visibility checks. [Current first page #331](https://github.com/gadgethd/ukmesh/pull/331)

The repeater page comparison used its actual 2,000-row request with eight
clients and 160 measured requests per window. With the original code, the two
control windows issued 156 and 155 map queries with HTTP p95 of 214.4 and
230.8 ms. In the two intervening candidate windows, query counts fell to 65
and 62 and p95 to 157.8 and 171.5 ms. The response data matched in every
window. The 1× latency target is 100 ms. This first-page comparison uses the
application's live snapshot selection, while the formal lookup matrix fixes a
timestamp and requests 1,000 rows.

The full-stack 1× comparison used the sealed historical baseline and candidate
`4f0376a4c944`. In the candidate's 15 completed eight-reader trials, map
first-page p95 ranged from 45.3 to 94.9 ms, next-page from 41.5 to
95.1 ms and regional-map from 26.6 to 40.4 ms. An eight-reader cache-miss
node-history trial reached 163.5 ms against the 100 ms limit. The paired
suite failed before completing its fixed-demand phase. An independent candidate
rerun recorded first-page p95 up to 99.5 ms, next-page up to 71.8 ms and
regional-map up to 35.2 ms. Its name-search p95 reached 108.6 ms.

The revised multibyte decoder used indexed raw prefixes when the receiver,
aliases and legacy spellings allowed it. In two comparisons on the retained
10× database, the old and revised decoders agreed in all 384 pairs per run.
The repeats sampled the same two-hop radio path used by the generated
workload. In the second comparison, median time fell from 2.30 to 1.76 ms
and p95 from 2.94 to 2.17 ms. A separate PostgreSQL fixture exercises
diverse paths, receiver trimming, aliases, collisions, legacy names and
malformed hashes. All six tests passed. [Decoder change #334](https://github.com/gadgethd/ukmesh/pull/334)

Four further wire runs used separate copies of the retained 1× dataset, the
same decoder, a 120 packets/second offer and 1,800 distinct packets per run.
Controls bracketed the two individual changes. All four runs recorded
1,800 broker acknowledgements, durable commits, ledger entries and distinct
WebSocket packets, zero duplicates and zero additional broker drops.

| Variant | Packet write statements | Historic relay updates | Time from first publication through drain | Mean time to wire acknowledgement |
| --- | ---: | ---: | ---: | ---: |
| Opening control | 450 | 1,800 | 25.78 s | 269.09 ms |
| Prepared write batches only | 348 | 1,800 | 21.46 s | 194.06 ms |
| Grouped relay hints only | 470 | 1,312 | 24.81 s | 233.87 ms |
| Closing control | 450 | 1,800 | 34.09 s | 361.71 ms |

The prepared writer reused a named statement on all 348 writes. Relay
grouping retained the same-time, network and prefix-width boundaries and
kept each packet's independent path-cache notice. [Packet writes #333](https://github.com/gadgethd/ukmesh/pull/333) · [Relay hints #335](https://github.com/gadgethd/ukmesh/pull/335)

The DEV controller also tried to resume archive replay before recording that
the original services had completed their restart. A full inventory verified
the restored stores, followed by replay and LAN access. The controller fix
records completion after both stacks start and before it resumes replay. [DEV recovery #330](https://github.com/gadgethd/ukmesh/pull/330)

The November 30 rehearsal ran candidate `9bfcdad259f9` with CoreScope
`0242c78e5183`. CoreScope completed its initial load of 688,567 retained
transmissions and 688,957 observations. The earlier memory proof covered
533,245 transmissions. During the measured window, the kernel killed the
CoreScope web process 11 times under its 512 MiB limit. The separate
ingestor kept running. The full stack also incurred sustained swap traffic.
The public WebSocket service received all 26,977 packet notifications Redis
had published at a late sample, while broker drops had already increased by
34,818. These aggregate counters include other traffic. The qualification
client recorded zero socket errors and zero unexpected closes. The last mixed-load
sample showed 34,998 additional broker drops. The 270 resource samples recorded
a 2.64 GiB runtime peak, 71.9 MiB of swap growth and a minimum 11.39 GiB free
disk. Sustained swap traffic, complete service coverage and stability failed.
The database connection reserve, durability and deadlock gates passed. Host swap
reads reached 8.91 GiB and writes reached 7.08 GiB across sampling. The
CoreScope ingestor retained all 72,000 ACK transmissions and observations.
Beacon retained 71,896 of each at its verification deadline. CoreScope failed
1,623 of 4,619 companion HTTP reads. Beacon completed 5,251 with zero
failures. UKMesh committed 64 of 160 expected auxiliary packet observations,
13 of 40 statuses and 17 of 40 tagged messages by the typed-traffic check.

After intake became idle, a read-only audit checked all 72,120 owned hashes.
It found 37,133 packet rows, 37,061 paths, 37,061 multibyte facts and 37,133
ledger rows. Counts were incorrect for 35,007 hashes. The audit took
15.46 seconds on the idle fixture. The original mixed-load database count
timed out at 30 seconds.

The changing CoreScope process identity prevented a guarded store switch
after measurement. The fixture web service temporarily used 768 MiB during
recovery. The controller verified the original stores and images, the
44-service inventory, the original 512 MiB limit, replay and LAN access
before the next test.

After that workload the same fixture held 760,687 CoreScope transmissions
and 761,117 observations. On the revised candidate, two canonical 10×
start attempts failed with an unhealthy CoreScope web service at 512 MiB
before any timed map requests. The kernel recorded OOM kills in that
container's cgroup. The original store switch completed its companion
startup with the normal 512 MiB limit after recovery.

A separate map-only comparison took a repeatable-read snapshot of the larger
10× fixture's map relations, including the stored identity sightings, and
copied it to a disposable database. The HTTP requests used the read-only API
role, a fixed snapshot timestamp and eight concurrent readers. Two controls
bracketed two candidate windows. Each window ran three 200-request trials
per route. The two full pages each returned 1,000 nodes and the regional
page returned 50. Response data matched across all 7,200 measured requests
for their respective routes. The disposable database was removed afterward.

| Map-only trial p95 on the larger 10× fixture | Historical baseline | Revised candidate |
| --- | ---: | ---: |
| First page | 56.0–84.7 ms | 49.1–102.7 ms |
| Next page | 47.4–99.3 ms | 46.9–85.6 ms |
| Regional map | 27.4–45.4 ms | 30.8–44.9 ms |

Both revisions met the 250 ms route target on the map-only copy. Its fresh
physical layout and absence of concurrent intake limit the comparison to
these endpoints under this workload. The full-stack startup failures above
remain part of the release decision.

The other retained 10× fixture started successfully with 480,000 CoreScope
transmissions at 512 MiB. With the full stack running, the candidate's
eight-reader next-page p95 was 65.7–107.3 ms and regional p95 was
34.2–62.9 ms. In the first warm trial, first-page p95 reached 332.7 ms
and name search reached 287.8 ms. First-page p95 in the following two
warm trials was 109.7 and 113.5 ms. A separate candidate run again missed
the 250 ms first-page limit at 281.4 ms. Its next-page and regional p95
stayed at or below 86.0 and 57.6 ms. The paired protocol stopped after
one pair and before fixed-demand testing.

The warm eight-reader stage counters cover all first-page map requests,
including filtered and regional requests. In the paired run, six of 817
shared database queries, including row transfer, exceeded 250 ms. In the
independent run, none of 689 exceeded 250 ms. Every final response write
in both runs finished within 100 ms. The HTTP timing includes client receipt.
These aggregate counters identify slow database work in the first run but
cannot attribute the repeated first-page spike to a single stage.

The first attempt at mixed traffic on this fixture stopped during the
30-minute fixture preparation deadline, before publication. Separate offline
preparation completed the retained visibility checks. Its full historical
path-fact statement then reached PostgreSQL's 15-minute maintenance
deadline. The original services were restored and verified between runs.

The submitted fixture-preparation change rebuilt all 840,831 eligible
observations in 27 writes inside one transaction. The rebuild took 382 seconds
and its longest write took 25 seconds. A comparison using an independent
rebuild matched every observation's stored fact fields, excluding maintenance
timestamps. The coverage interval, privacy generation and total row count also
matched. PostgreSQL tests covered equal timestamps and a failure injected
during the second batch. Offline preparation has a two-hour process deadline.
The timed workload keeps its existing limits. [Fixture preparation #337](https://github.com/gadgethd/ukmesh/pull/337)

The revised application then ran three minutes at 30 packets per second on
the alternate 10× fixture with the full stack. All 5,400 QoS 1 publications
and 18 auxiliary messages were acknowledged. At the 120-second drain
deadline, the public WebSocket had delivered 2,172 distinct packets with
3,228 missing, zero duplicates, zero socket errors and zero unexpected
closes. The sampled broker drop counter remained zero. The timed audit
found 3,215 hashes with incorrect counts. It found 2,196 packet and ledger
rows and 2,188 paths and facts. All resource checks passed in this short
window. The mixed HTTP workload returned successful responses, but p95
reached 1,382.9 ms for the map and 1,750.6 ms for the observer map.

PostgreSQL counted 277 packet-write statements averaging 1,011 ms between
the start of this check and the drain receipt. The separate writer and
visibility lock statements averaged 0.01 and 0.13 ms respectively. This
narrows the next investigation to work inside the write and its triggers
under concurrent reads.

The 40-minute run acknowledged 72,000 generated packets and 240 auxiliary
messages. By the 120-second deadline the socket had received 11,308 distinct
packets. There were 60,692 missing, zero duplicates, zero socket errors and
zero unexpected closes. The last native sample recorded 51,971 additional
broker drops. The timed database audit found mismatches for 60,663 of
72,120 hashes. It counted 11,464 packet and ledger rows and 11,436 paths and
facts. Map p95 was 1,576.4 ms across 477 requests, with three failures.
Observer-map p95 was 1,745.2 ms, with two failures. Both companion ingestors
stored all 72,000 ACK transmissions and observations. The resource checks
found 199.6 MiB of swap growth and sustained swap traffic. The services stayed
stable. This window started after the short run, with 20 intake deliveries
still queued and eight writes waiting to be batched at warm-up.

Once the accepted traffic drained and all 44 original DEV services were
restored, independent read-only audits rechecked both worksets. Every one
of the short run's 5,409 hashes had the expected database counts. In the
40-minute workset, 52,100 of 72,120 hashes still had incorrect counts.
The idle database held 20,030 packet and ledger rows and 19,986 paths and
facts for that workset.

During the 40-minute window, PostgreSQL recorded 177 calls to the
link worker's viable-pair query in an early sample. They took 68.5 seconds of
database execution time and read 1,787,275 shared blocks. From the
start of the long run through its drain, the same query ran 1,916 times,
accumulated 1,247.1 seconds of execution time and read 15,501,661 shared
blocks. PostgreSQL counts blocks fetched into its shared buffer pool. The
operating system's page cache can satisfy those reads. The synthetic
receiver was present in the node catalog but did not qualify as a positioned
repeater. The worker looked up the entire node and link graph on each cache
miss, then discarded the job because its receiver was still unavailable.
The follow-up checks missing endpoint IDs with the same eligibility filters.
A newly eligible endpoint still triggers a full graph refresh for its scope.
[Worker topology lookup #338](https://github.com/gadgethd/ukmesh/pull/338)

The worker comparison used one read-only repeatable-read snapshot and the
live worker role. The expanded fixture contained 557,532 CoreScope transmissions
and 557,577 observations. Two eight-job control windows took 3,108 and
3,117 ms. Each read the entire node list and viable-pair graph eight times.
The two candidate windows took 50 and 42 ms. Each performed eight indexed
endpoint lookups and zero full scans. All positioned nodes and 99,521 physical
pairs matched. Both versions also refreshed the graph when a required
eligible endpoint was missing from a stale cache. The revised runtime
image passed all 11 worker-boundary tests.

On the expanded 10× fixture the revised worker passed both single-reader
lookup modes. With eight readers and cache misses, first-page map p95
ranged from 53.2 to 337.6 ms over three trials. Next-page p95 stayed between
54.9 and 74.4 ms, and regional-map p95 between 31.2 and 124.6 ms. Node
history reached 374.9 ms. The candidate protocol stopped at the cache-miss
failure before the eight-reader warm mode. The three first-page trial p95s
were 337.6, 121.8 and 53.2 ms in order. That route made 145 map queries
averaging 57.2 ms through the application database wrapper, alongside
1,218 per-request visibility checks for 609 requests including warm-ups.

With the revised worker, the next three-minute mixed run acknowledged 5,400
packets and 18 auxiliary messages. The socket received 2,814 distinct packets
by the 120-second deadline, with 2,586 missing and zero duplicates, socket
errors or unexpected closes. The sampled broker drop counter stayed at zero.
The timed database audit found mismatches for 2,557 of 5,409 hashes.
All resource checks passed. Mixed map p95 fell from 1,382.9 to 1,165.5 ms
and observer-map p95 from 1,750.6 to 1,290.6 ms. The 357 packet-write
statements averaged 794 ms during the revised window. The retained fixture
grew between mixed runs, so these are sequential measurements.


## Final 40-minute result with the revised link worker

The map, ingestion and decoder image remained at `4f0376a4c944` for both
runs. The second window used the two worker modules from [#338](https://github.com/gadgethd/ukmesh/pull/338)
on the same DEV worker base image. The retained fixture held 557,532
CoreScope transmissions before the revised worker's qualification. Both
long windows used new packet identities and began with 20 intake deliveries
queued and eight writes waiting to be batched.

| 10× measure | Previous worker | Revised worker |
| --- | ---: | ---: |
| Broker-acknowledged packet publications | 72,000 | 72,000 |
| Distinct public packets by the drain deadline | 11,308 | 13,166 |
| Missing public packets at that deadline | 60,692 | 58,834 |
| Duplicate logical packets on the socket | 0 | 0 |
| Broker drop increase at the last native workload sample | 51,971 | 49,296 |
| Expected hashes with incorrect counts after intake settled | 52,100 | 49,554 |
| Full viable-link queries through drain | 1,916 | 44 |
| PostgreSQL shared blocks read by those queries | 15,501,661 | 506,837 |

The revised run also acknowledged 240 auxiliary messages. The public socket
recorded zero errors and zero unexpected closes. The 40-minute timed hash
audit reached its 30-second query timeout. The workload had already saved its
publication and drain counts. It stopped before writing the HTTP latency
summary for that window.

After intake settled, an independent audit of the same expected hashes counted
22,576 packet rows, 22,576 ledger rows, 22,529 paths and 22,529 facts from the
40-minute run. All 5,409 hashes in the three-minute workset had the expected
counts when checked after intake settled.

CoreScope and Beacon each recorded all 72,000 ACK transmissions and 72,000
observations. Minimum free disk was 13.10 GiB. Swap grew by 81.5 MiB.
The Mosquitto configuration reloader was unhealthy in five samples.
The resource checks also detected sustained swap traffic. Container restart
counts stayed stable. The retained dataset grew between the two windows, so
the change in delivery cannot be attributed to the worker alone.

Between SQL samples bracketing the revised window, PostgreSQL completed
1,847 packet-write statements averaging 1,366 ms. The separate writer and
visibility lock statements averaged 0.04 and 0.64 ms. In 250 samples that
caught an active packet write, PostgreSQL reported a data-file read 13 times
and no wait event 237 times.

After intake settled, three eight-observation writes against the same fixture
ran under the ingest role and rolled back. Execution took 339, 59 and 41 ms.
The packet insert was the longest named step in each plan at 246, 47 and
30 ms. Those times include dependent work. The standalone path decoder took
1.8–2.7 ms in four measurements and the privacy classifier took 0.7–1.5 ms.

For live delivery, start with the packet insert, its ledger claim and the
chunk triggers. Measure them under the same concurrent reads that produced
the 1,366 ms average. Compare committed rows per second with the incoming
30 packets per second before repeating the wire test.

For the first map page, correlate the slow eight-reader requests with pool
wait, visibility checks, shared query, serialization and client receipt in
the same trial. Preserve both visibility checks and the cursor snapshot.
The release gates remain 250 ms p95 at 10×, 72,000 distinct packets by 120
seconds after publication and zero database-count mismatches.

After qualification, the original DEV sources, stores and worker images passed the 44-service inventory at the configured 512 MiB CoreScope limit. Replay and LAN access were running.

CoreScope's DEV configuration sets a Go heap target of 256 MiB and leaves the
in-memory packet store uncapped. Its Audio Lab buckets currently scan the
resident packet slice. Before enabling a smaller store, give those buckets
retained-history reads and compare their output on records older than the
resident window. Check the remaining history consumers the same way. Then
repeat the grown-fixture cold start and the 40-minute live run under the
existing 512 MiB container limit. [Audio Lab handler](https://github.com/gadgethd/CoreScope/blob/0242c78e5183860929d4f629fb9c8258013fed0c/cmd/server/routes.go#L3226)

## Measurements on the retained DEV datasets

Clearing rebuildable Docker cache took available disk from 4.9 GiB to about
16 GiB. The rehearsal retained the application volumes, original databases and
the 10 GiB free-space gate. Measurements below use the installed DEV services.
The timed HTTP read tool loads the stated backend source for each window.

| Read workload | Observed result |
| --- | --- |
| Unmodified 1× | The fixture contained 174,192 observations. Zero public observations qualified for the seven-day observer window, so the first lookup stopped before latency measurement. The other retained 1× fixture also had zero qualifying observations. |
| 1× after controlled traffic | The existing 1× fixture passed all 19 typed-traffic checks, including 480 new UKMesh observations and ledger rows. On the packet-detail candidate the worst single-reader p95 was 86 ms. The eight-reader cache-miss map first-page p95 was 106, 57 and 115 ms across the three trials against a 100 ms gate. The paired protocol stopped at that failure. The response was 297,801 bytes. |
| Initial 10× | The fixture contained 2,157,330 observations and 11,092 recently eligible observations. The historical baseline's worst regional-map p95 was 3,317 ms with eight readers and cache misses. The initial candidate's single-reader trials passed. Its third eight-reader cache-miss trial exceeded 250 ms for packet detail (473 ms), a missing packet (398 ms), and the next map page (645 ms). The paired run failed. |
| 10× after the soak | On the refreshed 10× store, the historical baseline finished all four UKMesh HTTP modes. At eight readers, worst regional-map p95 was 1,122 ms on misses and 1,658 ms warm. CoreScope failed 403 of 5,162 companion requests, while Beacon passed all 5,238. The paired protocol stopped before it reached the packet-detail candidate. |

The first full-size soak stopped at its pre-publication baseline count with zero
events sent. [#313](https://github.com/gadgethd/ukmesh/pull/313) measured those
same 72,120 generated hashes in 10.86 seconds within the existing 30-second
deadline. The patched counter passed the pre-publication check on the next run.

The second run completed the 40-minute publication on the existing 10× stores.
The broker acknowledged **72,000 of 72,000** QoS 1 packets and **240 of 240**
auxiliary messages. At the 120-second drain deadline the UKMesh client had
received **21,357 of 72,000** expected live frames. The final parent-key count
hit its 30-second client deadline. After DEV returned to its original services, a separate read-only check of the
same 72,120 hashes finished in 16.84 seconds. It found 30,353 packet and ledger
rows, 30,308 path and fact rows, and 41,782 hashes with incorrect counts. The
120-second drain and in-run verification both failed.

The broker's dropped-message counter increased from 0 to 41,865 during the
measurement and drain. Scrapes showed 19–20 deliveries in the UKMesh intake queue,
one active handler and approximately one row per completed database batch. These
broker-wide drops are a separate signal from the count of missing live frames.
UKMesh persisted 42 of 160 expected auxiliary observations and ledger rows, 10
of 40 statuses and 13 of 40 tagged messages by the companion check. CoreScope
and Beacon each persisted all 72,000 ACK packets and observations, together with
all expected typed traffic. Health Check passed all five checks.

CoreScope's web process reached 509 MiB of working memory under its 512 MiB
container limit before the kernel killed it. Subsequent cold starts also ran out
of memory. CoreScope failed 1,440 of 5,148 read probes. Beacon passed all 5,330.
Across 340 steady resource samples the runtime peaked at 2,719 MiB, and all
samples met the available-memory floor. Swap growth was 58 MiB. The sustained
swap-traffic, healthy-service, resident-coverage and container-stability gates
failed. Keep promotion on hold for ingest throughput, live delivery and
CoreScope availability.

The initial 10× candidate loaded the installed checkout's backend source. Its
qualification-only controller revision was `2422374a`. That run predates
the packet-detail fix. It supplies a comparison point for that fix.

A later count over the same 10× workset confirmed the totals. Adding the
parent observation’s time bound directly to the path join let PostgreSQL scan
one eligible path chunk instead of seven. Query time fell from 4.71 to 1.37
seconds in the two diagnostic runs. [#313](https://github.com/gadgethd/ukmesh/pull/313)

On a disposable 1× database copy with 174,672 observations, migrations 143,
153, 155 and 156 took 0.53, 0.18, 0.60 and 0.27 seconds respectively. All 20
concurrent read and write-lock probes passed, the longest took 182 ms, and the
row count matched afterward. Both owner layouts, the three companion restore
checks, the 13-image release inventory, rollback failure handling and the
restricted Nginx edge also passed their local checks.

A 200-sample comparison on the same copy found that preparing the existing
visibility statement reduced median latency from 1.03 to 0.45 ms and p95 from
1.54 to 0.83 ms. The change preserves both per-caller database checks. A new
matched read run is still needed for the end-to-end map gate.
[#316](https://github.com/gadgethd/ukmesh/pull/316)

On the retained 10× database, [#318](https://github.com/gadgethd/ukmesh/pull/318)
reduced median multibyte path decoder time from 10.16 to 3.20 ms and p95 from
17.14 to 4.73 ms. Sixty alternating measurements per implementation returned
identical results for the same replay path. A disposable logical copy of 1×
then exercised the serial packet processor with two 160-packet windows per
implementation. Every window produced 160 ledger rows and 160 committed
callbacks. After ten warmups per window the original handled 44.6 and 52.4
packets/s. The candidate handled 60.7 and 71.0 packets/s. That test excludes
broker delivery, network WebSockets and concurrent companion reads.

[CoreScope #5](https://github.com/gadgethd/CoreScope/pull/5) reduced allocation
for a 650,000-row integer index from 18.9 MB to 6.3 MB. [CoreScope #6](https://github.com/gadgethd/CoreScope/pull/6)
reduced allocation for a 650,000-transmission graph snapshot from 20.8 MB to
5.6 MB. The complete server tests passed on both branches.

A cold-start comparison then ran the installed CoreScope server and the combined candidate separately on the same copied 10× database with 688,567 transmissions and 688,957 observations. Each used the 512 MiB container limit for at least 390 seconds. Peak sampled working memory fell from 500.9 to 468.2 MiB. The first populated packet response took 19.2 seconds on the installed server and 38.1 seconds on the candidate. Both stayed running and returned the same latest-packet response. The comparison used a single reader and a static copy. The mixed-load OOM, restart and availability checks remain open. [CoreScope combined candidate](https://github.com/gadgethd/CoreScope/pull/8)

The final UKMesh source also ran five public HTTP routes on a disposable logical copy of the retained 1× fixture. Each of three cache-miss trials used eight readers and 200 samples per route. Packet detail, missing packet and regional map stayed below 52 ms p95. First map-page p95 was **121, 86 and 82 ms**. Next map-page p95 was **101, 65 and 107 ms**. Both pages still breached the 100 ms gate. They carried 297,801 and 297,443 bytes respectively. These component runs excluded the companion request actors. Including warmups, each page received 609 requests and performed 1,218 required visibility checks. The first page ran its map query 184 times and the next page 189 times. On a fresh logical copy, PostgreSQL reported 5.6 ms planning and 8.5 ms execution for the first page, and 3.0 ms planning and 15.3 ms execution for the next page. Those timings exclude pool waits, row transfer, JavaScript encoding and HTTP delivery. Profile those stages under eight-reader contention while retaining both privacy checks.

The original host’s sealed historical read baseline uses an older backend dependency lock. In a separate checkout, the repository’s source and dependency verifier accepted the audited DEV base `9dac76fd22da` and the combined source `2ee6d8ec5a7e` as a lock-matched review pair. The historical host seal and the earlier measurements remain available. Use identified release inputs and record which pair was exercised on each run.

A short wire test on the same UKMesh candidate used a disposable 1× database, a separate Mosquitto instance with the retained DEV broker’s 10,000-message and 16 MiB queue limits, and separate Redis. The publisher received 1,800 QoS 1 acknowledgements in 59.97 seconds. The ledger, committed-packet callback and public WebSocket each accounted for all 1,800, with zero duplicate frames. Drain took 5.75 seconds and the broker reported zero drops. The ingest queue peaked at 20 and batches averaged one row and 24.3 ms. This exercised durable intake, database writes, post-commit relay work, Redis publication and public WebSocket authorization. The full companion and worker workload was absent.

An earlier diagnostic used a 1,000-message broker queue and overlapped another database copy. It delivered 1,665 of 1,800 frames by 120 seconds. Keep that observation separate from the DEV-configured run. The candidate still needs the 40-minute 10× mixed rehearsal and zero per-hash mismatches.

An earlier follow-up grouped matching map requests for eight milliseconds before dispatch. Two independent restores used alternating four- and eight-millisecond windows in A/B/B/A order. The longer window reduced map SQL executions from 803 to 473 and from 694 to 507. The first comparison improved from seven of twelve eight-reader p95 misses to two. Both versions missed twice in the repeat, where the worst p95 increased from 133.7 to 138.6 ms. Two variants that extended the wait only after a second request arrived also missed the latency target. The eight-millisecond change subsequently merged into development. [Map follow-up #320](https://github.com/gadgethd/ukmesh/pull/320)

## Baseline verification

All eight hosted CI jobs passed on the initial audit revision, including the TimescaleDB backfill, database audit, Workers and Compose, HopReach RF, frontend, monitoring and secret scan lanes. Local checks passed for the backend build, OpenAPI contract (76 API and 11 operator routes), six shared adapters, script typecheck, release inventory (ten images), live Compose rendering with fixture configuration, and the public website build and budgets. The existing release and Compose adoption drills also passed. The failures below exercise cases outside those checks. [Candidate CI](https://github.com/gadgethd/ukmesh/actions/runs/46066932673)

## Release blockers and cutover risks

| Priority | Finding and evidence | Fix and acceptance test |
| --- | --- | --- |
| Blocker | **A failed deployment smoke check can return success.** The deploy and rollback callers disable shell exit-on-error. Inside `smoke_service`, a failed container-health test or aggregate readiness probe can be overwritten by a later successful metrics check. With the actual function, a mock unhealthy region worker, failed backend readiness and available metrics returned exit **0**. [Smoke function and callers](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/scripts/replace-container.sh#L370-L439) | Return failure explicitly at every mandatory check. Extend the existing harness so failed readiness with working metrics triggers rollback, and failed readiness after rollback produces `rollback_failed`. Include a worker without a service-specific HTTP probe. |
| Blocker for a retained upgrade | **A clean restore cluster lacks the database roles that pending migrations require.** The drill creates a fresh PostgreSQL cluster and restores per-database dumps with ownership and ACL restoration disabled. CI separately bootstraps backend and reader roles. Migration 158 in an isolated PostgreSQL 16 instance returned `bootstrap role meshcore_owner is missing` and passed after the shipped role bootstrap. The drill also fixes its owner lookup to the separate database, while current main's restore fix targets the consolidated database. [Restore initialization](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/scripts/restore-drill.sh#L275-L330) · [CI initialization](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/docker-compose.ci.yml#L82-L92) · [Main restore fix](https://github.com/gadgethd/ukmesh/commit/06d56a0528e77a65d9c9e602a9dbf4b55cfc4841) | Provision the required roles before restore, reapply and verify grants for existing objects, and capture the owner database layout in the backup metadata. Restore representative consolidated and separate-owner fixtures. Require successful migration through 158 and an owner login, authenticated lookup and revocation under the runtime credentials. |
| Recovery gate | **The integrity check accepts an empty restoration of formerly populated tables.** It verifies nonnegative row counts and the length of two hashes. The exact predicate accepted zero packet and node rows with the MD5 of empty input. The backup manifest records file checksums but supplies no matching logical data baseline. The deployment gate also omits a comparison between the drill's `application_source_revision` and the proposed release. [Integrity check](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/scripts/restore-drill.sh#L478-L511) · [Backup manifest](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/scripts/backup.sh#L229-L245) · [Release receipt checks](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/scripts/replace-container.sh#L192-L210) | Capture deterministic counts and sample hashes from the same snapshot as each dump. Verify them after restore and exercise known owner relationships. Accept an expected-empty source explicitly. Reject a missing known row or a drill targeting another candidate. Keep the backup source revision distinct from the candidate used to verify it. |
| Integration blocker for promotion to current main | **The branches have six textual merge conflicts.** A Git merge simulation reported conflicts in the restore drill, frontend package, bundle budgets, two layouts and map documentation. Three commits are unique to main, covering the restore fix, the `/tropo` forecast and MapLibre 6.19 worker setup. DEV still pins 6.11.2. [Forecast commit](https://github.com/gadgethd/ukmesh/commit/a045f51609ca666ea88a2820e1bb0bbfae6042a3) · [Map and worker commit](https://github.com/gadgethd/ukmesh/commit/e7c0c3cb5382f4021ee7604eb8366c6fc0586f28) | Reconcile those changes once, regenerate the lockfile with the selected versions and rerun both website and app budgets. Verify the forecast route and real renderer/worker startup on desktop and mobile. Update the DEV migration guide against the reconciled ledger, including the radio and owner-grant migrations now numbered 157 and 158 on DEV. |
| Downtime risk | **Migrations can block live reads and writes.** Migration 143 builds a packet index transactionally and explicitly defers online rollout. Migration 153 clusters `core.nodes`, which excludes both readers and writers. Migrations 155 and 156 also build packet indexes with 60-second statement timeouts. Production completion times are unknown. [Migration 143](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/backend/src/db/migrations/143_observer_source_lookup.sql) · [Migration 153](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/backend/src/db/migrations/153_node_lookup_heap_locality.sql) · [PostgreSQL index locking](https://www.postgresql.org/docs/16/sql-createindex.html#SQL-CREATEINDEX-CONCURRENTLY) · [CLUSTER locking](https://www.postgresql.org/docs/16/sql-cluster.html) | Replay the actual pending ledger on a restored TimescaleDB copy with concurrent ingest and map reads. Record per-step lock waits, blocked request time, remaining disk, WAL, MQTT backlog and drain time. Use the measured maintenance window or qualify a version-compatible staged migration. Preserve already-applied checksums. |

**The integrated DEV site has a separate release decision.** The website enables embedded CoreScope, Beacon and Health Check through the LAN configuration. Its deployment and backup tooling includes DEV-specific handling for CoreScope SQLite and Beacon PostgreSQL. If the production release promises that experience, identify the production image owner, public data projection, routing, backup and rollback for each companion. The ten-image UKMesh release inventory alone does not supply that evidence. [Site configuration](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/frontend/src/config/site.ts#L20-L35) · [Companion backup coverage](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/scripts/full-dev/qualification/backups.py) · [Integration decisions](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/docs/integration/decisions.md)

## Application bugs

| Affected path | Observed behavior | Resolution and regression test |
| --- | --- | --- |
| UKMesh repeater search | The built website served through the pinned Nginx image returned HTTP 200 and `Permissions-Policy: geolocation=()` for `/repeater`, `/repeater/` and `/repeater?q=radio`. Nginx evaluates the rule against the internally served URI. The browser cannot grant the location request used by **Find nearby**. [Nginx policy](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/nginx.website.conf#L11-L14) · [Prerender routing](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/nginx.website.conf#L129-L145) | Set a same-origin geolocation policy consistent with the pages sharing the SPA document, or start a new document on entry to the permission-enabled route. Keep camera and microphone disabled. Use the actual Nginx image and a browser with a known location to verify direct entry, query strings and navigation from `/docs`. |
| CoreScope packet filters | Two overlapping calls to the pinned packet loader rendered the new filter first, then replaced it with the older result when that request completed. Region, area and filter changes all call this loader. [Pinned loader](https://github.com/gadgethd/CoreScope/blob/e1118fb9e3bcbff6c0a108caa76503b4210cf4f5/public/packets.js#L1686-L1705) | Give each load a sequence number and let only the active request update rows, errors, loading indicators and expanded details. Cancel superseded reads where possible. Force reversed response order in a companion regression test, then update the UKMesh submodule pin. |
| HopReach public RF acquisition | With two eligible nodes at one visibility generation, the actual HTTP handler over a query fixture returned totals **2, 2, 0** for offsets **0, 1, 2**. It reads the window count from the first returned row, so an empty page loses the total. This affects callers requesting the end boundary. [RF node handler](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/backend/src/api/hopreachCompatibility.ts#L233-L250) | Return the count independently of page rows within the same SQL snapshot. Retain both visibility checks. Test zero eligible nodes, the exact end, beyond the end and a generation change between reads. |

## Optimization priorities

1. **Defer the full repeater inventory on ordinary searches.** Opening the page currently starts a sequential walk of up to 100 pages of 2,000 nodes even when the visitor opens a single repeater or uses the existing search endpoint. Use scoped search and exact-ID lookup for those paths. Load coordinates for nearby search on demand, keeping location on the device and preserving the scope and privacy-generation checks. Compare request count, bytes, retained heap, time to first result and nearby-result parity on the 1× and 10× fixtures. [Snapshot paging](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/frontend/src/pages/ukmesh/UKRepeaterSearchPage.tsx#L110-L146) · [Page startup](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/frontend/src/pages/ukmesh/UKRepeaterSearchPage.tsx#L245-L278)
2. **Reduce the initial CoreScope packet response.** The desktop loader requests up to 50,000 packets and builds a hash index before rendering. Mobile requests up to 1,000. Compare a first screen plus cursor paging against today's loader on the same retained data. Check exact totals, hash deep links, expanded observations and live inserts. Measure compressed bytes, first usable rows, browser heap and server peak memory. [Packet limits](https://github.com/gadgethd/CoreScope/blob/e1118fb9e3bcbff6c0a108caa76503b4210cf4f5/public/packets.js#L756-L758) · [Load and indexing](https://github.com/gadgethd/CoreScope/blob/e1118fb9e3bcbff6c0a108caa76503b4210cf4f5/public/packets.js#L1686-L1724)
3. **Protect the public home page's remaining headroom.** The local build measured **102.0 KiB of gzip JavaScript against 105 KiB** for the home route. Whole-website JavaScript was **818.3 KiB against 850 KiB**. Rebuild after integrating main, measure the initial dependency graph and run the real browser navigation budget before moving optional code or changing a ceiling. [Route budgets](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/frontend/scripts/route-budgets.json) · [Artifact budgets](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/frontend/scripts/check-performance-budgets.mjs)

4. **Cut unnecessary database work in the tagger.** Its candidate query returns decrypted sender and message text. The worker discards those two values and fetches them again when it authorizes the external classification call. It also sends one separate tag-existence query per candidate. Return only candidate keys and fold the duplicate-tag check into the per-attempt lookup. Keep the fresh visibility check immediately before every classification attempt. Compare bytes and SQL round trips per 200-candidate batch, including retries and a mid-batch privacy change. [Candidate SQL](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/tagger-worker/tagger_repository.py#L150-L173) · [Worker loop](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/tagger-worker/tagger_worker.py#L101-L116)

## Full codebase audit sequence

| Order and proposed lead | Work | Evidence required to close |
| --- | --- | --- |
| 1. Release engineering | Inventory the actual deployed SHA, image digests, Compose overlays, broker identity, database targets, migration ledger, companion versions and public routes. Decide which companion features ship. Reconcile main and freeze one candidate SHA. | A reviewed delta from the running deployment to the candidate, including ownership for every public route and persistent store. |
| 2. Database and operations | Fix recovery and deployment checks. Run fresh install, retained upgrade, repeat migration, interrupted migration and previous-image rollback. Exercise separate and consolidated owner layouts, roles, broker ACLs, Redis queues and companion restores in scope. | Signed, candidate-specific restore evidence, matching data samples, measured outage and rollback times. Demonstrate the project's 24-hour recovery point and four-hour recovery time objectives. [Recovery runbook](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/docs/runbook-backup-restore.md) |
| 3. Backend and worker owners | Trace a synthetic packet through MQTT, persistence, live delivery, links, tagger, spam, region snapshots and RF publication. Cover duplicates, restart, retry, backlog, owner revocation and visibility changes. Check public HTTP, WebSockets, cached results and companion projections on the same generation. | Reconciled packet, observation and queue counts. Restricted records disappear across every public surface. Each worker shows completed work and recovers after dependency loss. Qualify Standard and Precision with the intended external worker if RF is in scope. |
| 4. Frontend and companion owners | Run desktop/mobile journeys against the release images and Nginx. Cover map worker startup, feed filters, repeater location, owner sign-in and revocation, forecast, health check, route fallbacks and old open tabs through rollback. Review accessibility and cold-route budgets. | All advertised journeys pass at the production origins, including the three regression cases above wherever their services ship. |
| 5. Performance and operations | Run three matched 1× and 10× read pairs, then the existing 40-minute mixed-load rehearsal. Profile SQL, pool waits, browser and server memory, disk, swap and worker queues. Collect chart or spam plans only when current measurements show a problem. | Eight-concurrent-reader p95 ≤100 ms at 1× and ≤250 ms at 10×. Reconcile 72,000 acknowledgements and live frames, zero hash mismatches, drain ≤120 seconds, required service coverage and the documented resource limits. Earlier runs reported a CoreScope OOM and sustained swap pressure. Later short runs verified a memory improvement. The handoff still calls for a full run on final source. [Qualification gates and prior measurements](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/docs/lean-runtime-handoff.md) |
| 6. Release engineering and operations | Rerun CI on the frozen candidate. Verify dependency and image scans, signed digests, SBOMs, production configuration and alert delivery. Rehearse the combined-to-split MQTT handoff using the same broker session. Exercise the signed rollback with queued traffic and an already-open browser. | One evidence set binds the release, restore, load, browser and rollback results to the same candidate. Record the prior digest, rollback trigger and operator before scheduling cutover. [MQTT handoff](https://github.com/gadgethd/ukmesh/blob/9dac76fd22dae725489120a2fa16b7634854bfd8/docs/operations.md#restart-mqtt-ingest-or-the-api-independently) |

The initial audit below the implementation and measurement updates used targeted repository-wide verification. Production access, a private backup, a signed candidate deployment, the real GPU worker and a final-source full-stack soak were outside the evidence collected here.
