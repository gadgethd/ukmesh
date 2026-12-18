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
- `region-snapshot.json`, `relay-areas.json` and `repeater-paths.json` contain
  aggregate evidence for the two network maps.
- `weather/index.json` and `weather/step-*.png` hold a dated forecast fallback.
  Without local rasters the page requests them from the site's forecast service.
  Newer forecasts come from the service.

For subsequent forecasts, publish the [DEV forecast images](../../tropo-worker/README.md#glass-on-dev)
to the directory served at `/tropo/data/`. The client picks up a newer cycle
on opening the forecast. The site bundle can keep its dated fallback.

The server must provide the normal DEV runtime configuration, API, forecast
and tool routes. Deploy only the DEV build at the site root. Keep the
current tool installations intact.

## DEV data and controls

- The locator and international count classify unrounded positions against
  the same UK geometry. Regenerate the adapters with
  `node scripts/generate-shared-contracts.mjs` at the repository root.
  `node frontend/glass/generate-coastline.mjs` redraws only the simplified
  outline. The archive already groups sites into approximate areas.
- The topology view plots every pair with at least four distinct packets.
  Cyan marks four or more packets in each direction. Grey links have fewer
  than four in at least one direction. Selecting a repeater shows both counts.
- Home and Statistics default to DEV network data. Packet receptions count
  observations, including copies heard by different receivers. Both views
  sum the same UTC intervals up to the chart snapshot cutoff. Zero, no
  report and a failed refresh have separate states.
- Choose each Home archive explicitly. The chart link carries the source
  and cutoff to Statistics. To test examples directly, open
  `/stats?source=example`. The Spam Watch simulation and owner preview stay local.
- Existing owners can open `/login?view=link-repeater`. The same signed-in
  account is required throughout verification. An existing device only needs
  proof of ownership. A new board can use the MCRS setup from this page.

## Measuring the site

```sh
BASE=https://dev.ukmesh.com npm run --silent bench:glass > /tmp/ukmesh-pages.jsonl
```

Set `PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH` for an installed Chromium-family browser.
The script visits every internal destination sequentially with a new browser
context per page and pre-existing consent. Mobile uses a touch viewport and 2×
pixel density. There is no network or CPU throttling. Timings are milliseconds.
The content selector measures the arrival of page content or the embedded
document, not the completion of map tile rendering. Paint, layout shift and
transfer sizes are for the top-level page. Cross-origin transfer sizes may be
hidden by the browser. The script observes another 2.4 seconds after page load.
Its long task total covers this measurement window and differs from Lighthouse TBT.
