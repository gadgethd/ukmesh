# UKMesh release qualification, 5 December 2026

**Production hold.** The retained full mixed run must deliver all 72,000 distinct MQTT packet identities over both public WebSocket formats within the native drain deadline. The workload also exercises a scoped socket, 3,840 concurrent-eight HTTP reads, 160 auxiliary observations per public subscriber, live enrollment and original-store recovery.

## Most recent scored result

The 10× run on `cf668508` stopped during a host stall. At its last checkpoint, the publisher had 32,000 broker acknowledgements. Legacy, columns-v1 and scoped each had 30,019 distinct in-order deliveries with zero duplicate frames, sequence errors or unexpected closes. The remaining publications were never exercised by the complete mixed workload. The detached database audit found 32,001 observations in each of the four tables and rejected one identity. The DEV run therefore cannot certify the acknowledged cohort or release.

The sampler last measured 12.171 GiB free and 124.30 MiB peak steady swap growth before losing coverage. Its subprocess exceeded 120 seconds. Post-stop I/O pressure remained high. The original 44-service inventory, broker and UIs were verified, and only the disposable copy was retired. A fresh restore verified all four original DEV stores in 540.69 seconds. PostgreSQL restored 151 UKMesh tables, 36 owner tables and 55 Beacon tables. CoreScope restored 27 tables with a passing integrity check and zero foreign-key violations.

## Follow-up evidence

- Resource sampling now identifies the specific failing probe and records host I/O and memory pressure. Docker inspection fell from 504,041 to 12,276 bytes across 38 running services, with every required field identical. [Sampler PR](https://github.com/gadgethd/ukmesh/pull/484)
- Committed historic relay hints batch briefly without moving acknowledgements after map work. Each prefix keeps its latest actual timestamp. The PostgreSQL regression checks stale and locked rows, mixed-case duplicates, prefix ambiguity and network isolation. [Relay hints PR](https://github.com/gadgethd/ukmesh/pull/485)
- Both regional readers returned 570,667 ordered 92-day groups with identical field digests. The new source transaction released its snapshot in 21.548 seconds and completed draining in 35.005 seconds. The original hash-range reference ran afterward in 100.109 seconds at the same cutoff. In a separate execution, the new query used 416,194,560 bytes of temporary files under the 512 MiB cap and held no source xmin while draining. The real PostgreSQL regional suite passed all 12 checks locally. [Regional reader PR](https://github.com/gadgethd/ukmesh/pull/486)

The signed production restore and rollback remain workstation checks. Their evidence must cover the previous immutable digests for all 13 services. The physical radio enrollment test and legacy broker access review also remain separate.

## Earlier retained-dataset trials

| Runtime | Full mixed 10× result | Independent checks after the stop |
| --- | --- | --- |
| `0fd609e0` | The steady host swap guard stopped the test after 182 seconds at +133.84 MiB. The last checkpoint recorded 4,000 acknowledged publishes, 3,441 packets on each socket and 216 completed HTTP reads. | All 4,000 acknowledged identities reconciled and replayed. One paired short-search trial reached 276.70 ms p95 against 250 ms. |
| `ea56d37d` | The guard stopped the test after 1,282.5 seconds at +129.34 MiB. Minimum free disk was 12.88 GiB. At the last checkpoint both public subscribers and the scoped subscriber had each seen 26,262 distinct packets in order. The publisher had 36,000 acknowledgements. Two enrollment bursts passed and 1,920 HTTP reads completed. | Each subscriber subsequently replayed all 36,000 once in order. All four stores contained the same 36,000 identities. All six paired-read windows passed, including 48 comparisons. |

On `ea56d37d` the slowest 10× paired concurrency-eight p95 values were 212.83 ms for the first map page, 171.58 ms for the next page, 239.77 ms for short searches and 153.32 ms for history. During mixed traffic, links, feed, observation map and history reached 1,097, 1,325, 1,131 and 1,246 ms p95 against the 1,000 ms limit.

The native cold chart published generation 11 in 142.613 seconds. Under mixed load a later refresh waited 575.148 seconds before computing for 41.50 seconds. The first operations check rejected an outdated visibility generation. Once both scopes published generation 12, all 240 paired operations checks passed. An independent query recomputed all 17 stored chart fields over 769 intervals and 913,107 facts with zero mismatches.

## Changes since those trials

- The DEV site release and rollback paths create the nested forecast directory before mounting the frontend bundle read-only. [Forecast mount fix](https://github.com/gadgethd/ukmesh/pull/480)
- Historic path identity lookup stops once it finds two eligible conflicting relays for a prefix. Regression coverage includes ambiguity, network isolation, stale timestamps and locked rows. [Path identity fix](https://github.com/gadgethd/ukmesh/pull/481)
- A periodic national-chart refresh can now request a handoff from the regional worker and rechecks the visible generation after acquiring admission. [Chart handoff](https://github.com/gadgethd/ukmesh/pull/482)
- The regional worker uses a bitmap scan for packet hash ranges and releases that planner setting at each checkpoint. Trials on the retained database preserved the grouped output. [Regional query change](https://github.com/gadgethd/ukmesh/pull/483)

The first startup on `cf668508` published the national chart at visibility generation 12 in 137.970 seconds and the test chart in 61 ms. Before traffic started, an extra SQL diagnostics process inherited a lease variable without its file descriptor. The controller stopped the attempt, returned all 44 original services and retired the scratch copy. Packet and HTTP counts for that attempt were zero. The retry passes the validated descriptor to the child and records optional diagnostic failures separately from native qualification.

On the next full mixed attempt at `cf668508`, the stock sampler recorded 32,000 acknowledged publishes and 30,019 packets on each of the three live clients. The last saved checkpoint had 1,712 completed HTTP reads. The native sampler failed with a 120-second subprocess timeout during sustained host pressure. Its last complete samples showed peak steady swap growth of 124.30 MiB and minimum free disk of 12.171 GiB. The sampler lost coverage during the subsequent stall.

Before the regional fetch began, the measured packet-write statements processed 3,590 rows over two minutes, while historic relay hints accumulated five seconds of database execution. In the next two windows, the region query read 505,225 and 526,137 shared blocks. Packet writes processed 3,079 and 2,805 rows and relay hints accumulated 20 and 36 seconds. A controlled PostgreSQL experiment reproduced one mechanism. With an idle repeatable-read snapshot, the same hint consumed 106, 352 and 682 shared-buffer hits after 200, 800 and 1,600 hot updates. With no held snapshot it remained at 31. Commit and ordinary vacuum restored it to 31. [Database regression experiment](https://github.com/gadgethd/ukmesh/actions/runs/47474937841/job/145532047004)

The sampler now identifies which Docker or database probe timed out, reports host I/O and memory pressure and withholds private command arguments. For 38 DEV containers, its Docker output fell from 504,041 to 12,276 bytes. Each retained field matched the original inspection. [Resource sampler](https://github.com/gadgethd/ukmesh/pull/484)

Post-stop reconciliation found 32,001 persisted observations for the first 32,000 acknowledged identities in each of the four stores. A single identity failed the independent audit. The run did not certify delivery for that cohort. A narrowly scoped post-failure cancellation of one read-only regional fetch let the remaining broker backlog drain to 33,386 durable acknowledgements. The native inventory proved that all 44 original DEV services returned, and the disposable 10× clone was retired with its input preserved.

The first chronological probe on the detached retained copy matched all 65,365 ordered group rows across 131,072 raw observations. The two chronological executions took 2.89 and 3.03 seconds. The four-band hash executions took 4.17 and 3.54 seconds. The chronological executions read 8,554 and 11,750 shared blocks against 31,888 and 26,076, with about 28 MiB of temporary blocks written per execution. This sampled one part of the source. The separate synthetic migration test checks the held cursor against the existing reader and validates snapshot release before the application consumes any group rows.

The follow-up batches best-effort historic relay updates while retaining the latest precise timestamp for each prefix and passing on every independent path-cache notice. The regional change bounds temporary files, preserves the exact public grouping and releases the source snapshot before decoding. [Relay hints](https://github.com/gadgethd/ukmesh/pull/485) · [Regional snapshot](https://github.com/gadgethd/ukmesh/pull/486)
