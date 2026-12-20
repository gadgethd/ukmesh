# Glass for the DEV website

Glass lives at the root of the DEV domain. The dashboard, normal website build,
CoreScope and Beacon keep their existing entry points. The Glass build creates
a temporary copy of the shared frontend, overlays the files in this folder,
type checks the result, then emits only to `frontend/glass/dist`. It rejects a
non-DEV build target. Edit this folder for pages that exist here and
`frontend/src` for shared modules.

From `frontend/` run the following commands.

```sh
npm ci
npm run test:glass
npm run test:glass:browser
npm run build:glass
```

The browser tests use Playwright Chromium or the executable specified in
`PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH`. They build into a temporary directory,
start a loopback preview and run every `*.browser.test.ts` suite in the Glass
overlay plus the shared MCRS flasher suite. They cover source changes, failed
refreshes, repeater bookmarks and the owner portal as well as the maps.
The forecast test holds back the map download and checks the
timeline, touch controls and device rotation. The radio, firmware and owner
services are fixtures. No real accounts or devices are needed.

Clean checkouts use a small set of example repeaters. For the deployed DEV
version, set `UKMESH_GLASS_ARCHIVE` to the absolute directory containing
the approved public aggregates before testing and building. The build copies
only the seven named JSON inputs and the forecast manifest and PNG frames.
Keep the archive outside Git. Never point it at a database export.

- `records.json`, `repeater-directory.json`, `recent-records.json` and
  `density.json` hold the public repeater directory, reception buckets and map cells.
  Give each record a permanent numeric `id`. Leave gaps for withdrawals.
  Only the initial twelve records in their original order can use the legacy
  format without IDs. The build checks for duplicates and mismatched recent
  entries before staging a release.
- `region-snapshot.json`, `relay-areas.json` and `repeater-paths.json` contain
  aggregate evidence for the two network maps.
- `weather/index.json` and `weather/step-*.png` hold a dated forecast fallback.
  Without local rasters the page requests them from the site's forecast service.
  Newer forecasts come from the service.

For subsequent forecasts, publish the [DEV forecast images](../../tropo-worker/README.md#glass-on-dev)
to the directory served at `/tropo/data/`. The client picks up a newer cycle or a corrected
publication of the same run on opening the forecast. The site bundle can keep its dated fallback.

The server must provide the normal DEV runtime configuration, API, forecast
and tool routes. Deploy only the DEV build at the site root. Keep the
current tool installations intact.

## DEV data and controls

- The locator and international count classify unrounded positions against
  the same UK geometry. Regenerate the adapters with
  `node scripts/generate-shared-contracts.mjs` at the repository root.
  `node frontend/glass/generate-coastline.mjs` redraws only the simplified
  outline. The archive already groups sites into approximate areas.
- Home and Statistics default to DEV network data. Packet receptions count
  observations, including copies heard by different receivers. Both views
  sum the same UTC intervals up to the chart snapshot cutoff. Zero, no
  report and a failed refresh have separate states.
- Quick return visits reuse the last validated chart figures in the same
  tab for up to 30 seconds. A change of network or privacy generation,
  an explicit refresh or returning to a hidden tab requires a fresh read.
  Home cannot supply the detailed Statistics view. HTTP reads still use
  `no-store` and the chart API retains its existing request limit.
- Choose each Home archive explicitly. The chart link carries the source
  and cutoff to Statistics. To test examples directly, open
  `/stats?source=example`. The Spam Watch simulation and owner preview stay local.
- Existing owners can open `/login?view=link-repeater`. The same signed-in
  account is required throughout verification. An existing device only needs
  proof of ownership. A new board can use the MCRS setup from this page.

## Reading the counts

**International nodes.** Statistics counts public nodes heard in the past
hour in the mapped areas of Belgium, Denmark, Finland, France, Germany,
Italy, the Netherlands, Norway, Poland, the Republic of Ireland, Spain and
Sweden. No reply is required. The query skips missing or zero coordinates
and excludes the UK and Crown dependencies. It allows up to 250 metres
offshore along generalised coastlines. Land borders have no allowance.
The [stats API](../../backend/src/api/contracts.ts) reports a number only
when eligible nodes heard in the past seven days have at least 20 lifetime
adverts between them. A count below that threshold appears as a status.

**Regions.** Share uses distinct flood packets across the listed scopes.
A scope needs four packets. A named area needs an unambiguous two- or
three-byte repeater ID on at least three packets and at least 10% of the
scope's traffic. A packet may cross several areas. The map rounds positions
to a 0.05° grid and draws outlines where nearby observations support them.
Relay and traffic filters change the dots. Totals and outlines cover the
whole scope. These observations cannot confirm membership or coverage.

**Topology.** Each link needs four distinct flood packets with adjacent,
unambiguous three-byte repeater IDs. Out and In use the selected repeater
as the reference. Repeated receptions count once. A packet seen in both
directions counts once under Both paths and only towards the total. Cyan
marks at least four packets each way. Grey links fall short in one or both
directions. A bridge connects otherwise separate groups in this sample.
Other routes may exist outside the recorded paths.

**Repeater details.** Signal readings use up to 500 of the newest packet
observations sent or received by the node in 24 hours. The receiver measures
RSSI and SNR. A link counts as active after one recorded packet in 72 hours,
including relayed traffic. The terrain model (ITM) estimates path loss.

## Measuring the site

From `frontend/`, choose the isolated DEV site or a loopback preview with
the same routes and data. These checks never target the production site.

```sh
BASE=https://dev.ukmesh.com npm run --silent bench:glass > /tmp/ukmesh-pages.jsonl
BASE=https://dev.ukmesh.com node scripts/check-glass-packets.mjs
```

Set `PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH` for an installed Chromium-family
browser. The first command runs five visits per route and profile, sequentially,
rotating the first route. Each visit uses a fresh context with pre-existing
consent. For a smoke test, select routes and shorten the run.

```sh
BASE=https://dev.ukmesh.com PROFILE=constrained RUNS=1 npm run --silent bench:glass -- / /repeater /regions /topology /tropo
```

| Profile | CSS viewport | Pixel ratio | Conditions |
| --- | --- | --- | --- |
| desktop | 1440 × 900 | 1 | Unthrottled |
| mobile | 390 × 844 | 2 | Touch, unthrottled |
| constrained | 390 × 844 | 2 | Touch, 4 Mbit/s down, 1 Mbit/s up, 80 ms latency, 2× CPU slowdown |

Keep the browser, host load, archive, consent and network profile consistent.
Record the revision, browser version and date alongside the JSON lines.
The script stops on HTTP 429. A missing result, error, unexpected overflow
or incomplete map requires investigation. Keep failures in the report.
The lab records page errors, HTTP errors and failed connections by category.
Requests cancelled by the browser are counted separately in `aborted`.
Closing the test context ends collection.
Do not replace failed visits with successful reruns.

- Times are milliseconds from navigation, except for action duration. Compare
  the median of five constrained visits. Investigate Home's hourly control
  above 2,000 ms, modelled weather above 3,000 ms, and visible Regions or
  Topology features above 3,500 ms.
- `firstControl` measures the available input, `content` the useful data and
  `action` a subsequent interaction with a verified result. Navigation paint
  and action duration are separate measurements. None measures field INP.
- For maps, `source` marks the first observed local source, `content` the
  first queryable visible features or the selected rendered texture, and
  `complete` the settled normal map. A fallback or saved run is labelled
  separately. Never compare a feature time to a previous tile completion.
- Paint, layout shift, long-task time, exposed transfer size and
  `topFrameRequests` cover the top frame. Cross-origin sizes can be withheld.
  `requests` also counts requests initiated by the embedded frames. Samples
  close 2.4 s after both load and the readiness check, before the action.
  The long-task measure sums time over 50 ms per task in this window.
- Output excludes request URLs, names, typed values, coordinates and payloads.
  Keep all run artifacts local. Browser tests also cover hidden controls,
  tile and forecast failures, slow styles, empty sets, retries and missing WebGL.

## Companion checks on DEV

The host team checks the frame and the fallback. For sign-off, ask each tool
maintainer to verify the read-only task and the impact of missing resources
on the deployed DEV versions. Record any disagreement before promotion.

| Tool | Read-only check | Known gaps to verify |
| --- | --- | --- |
| CoreScope | Wait for visible map tiles, zoom once and check the new view. | The DEV proxy omits cache, area and geography configuration, statistics, packet timestamps and the neighbour graph. Local defaults still allow the map to open. Check filters, counters, playback and neighbour detail separately. |
| Beacon | Open a packet and check for an observation. On an empty feed, open the type filter. | A missing theme catalogue uses the built-in palette. Check the two widths and empty state. |

The lab classifies only these known 404 paths separately. All other unexpected
failures stay visible. The second command above verifies the installed Beacon
interface with synthetic history and detail responses confined to that browser.
It blocks sockets, writes and third-party requests. Never use that result as
evidence that the upstream packet feed contains live observations.

## Operator checks before release

Use the separate private five-task kit with consenting operators and test
accounts. Keep the forms and contact information outside the repository.
Exercise the quiet network, second-board path, asymmetric link, overlapping
areas and delayed forecast. Record the first unaided response and confidence.
Investigate confident mistakes, revise the relevant flow and repeat the task.
Check the mobile experience with a real touch device and screen reader, plus
keyboard use, motion and display contrast on physical hardware. Browser
automation cannot establish operator comprehension.
