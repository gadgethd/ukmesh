# UKMesh Regions browser suite (#701)

The requested baseline at `63dd5645e5a24c2552d2b1cb398c78eb9b99bfc2` failed all four tests. With dependencies, browser, URL and test source held constant, setting `VITE_BUILD_TARGET=public-website` on the Vite process made all four pass. The unset build target and empty app hostname select the dashboard in `frontend/src/main.tsx`. The public router owns the Regions page. Each baseline failure was a dev-server configuration issue.

## Baseline evidence

From `frontend/`, using Node 22.22.2 and npm 10.9.7:

```sh
npm ci
npx playwright install chromium
npm run dev -- --port 4205 --host 127.0.0.1
# In another terminal in frontend/
REGIONS_BROWSER_TESTS=1 REGIONS_TEST_ORIGIN=http://127.0.0.1:4205 npx tsx --test src/pages/RegionsPage.browser.test.ts
```

Verbatim failure messages from the baseline TAP output (terminal colors removed):

```text
not ok 1 - regions survive repeated style loads with current filters and visibility
locator.waitFor: Timeout 60000ms exceeded.
Call log:
  - waiting for locator('.regions-page__map canvas') to be visible
```

```text
not ok 2 - a stalled sprite shows a visible failure and retry restores the map
locator.waitFor: Timeout 60000ms exceeded.
Call log:
  - waiting for locator('.regions-page__map canvas') to be visible
```

```text
not ok 3 - style-http-error is visible and retry can recover
expect(locator).toBeVisible() failed

Locator: locator('.regions-page__map').getByRole('alert')
Expected: visible
Timeout: 60000ms
Error: element(s) not found

Call log:
  - Expect "toBeVisible" locator('.regions-page__map').getByRole('alert') with timeout 60000ms
  - waiting for locator('.regions-page__map').getByRole('alert')
```

```text
not ok 4 - webgl-unavailable is visible and retry can recover
expect(locator).toBeVisible() failed

Locator: locator('.regions-page__map').getByRole('alert')
Expected: visible
Timeout: 60000ms
Error: element(s) not found

Call log:
  - Expect "toBeVisible" locator('.regions-page__map').getByRole('alert') with timeout 60000ms
  - waiting for locator('.regions-page__map').getByRole('alert')
```

The first two timeouts waited for the Regions canvas. The other two waited for its alert. On the corrected server the style-replacement, sprite-stall, HTTP 503 and unavailable-WebGL cases all reached their original assertions. A separate fixture defect surfaced during this control run: Chromium logged `The source image could not be decoded.` The old PNG's IDAT checksum was invalid. The revised sprite test serves a valid pixel and requires MapLibre to expose the named image after retry.

## Running the regression

Start the public site from `frontend/`:

```sh
VITE_BUILD_TARGET=public-website npm run dev -- --host 127.0.0.1 --port 4205 --strictPort
```

The new independent Regions job in `.github/workflows/ci.yml` runs on pushes and pull requests. It installs the locked dependencies and Chromium, waits for local Vite, enables the suite and releases the listener on exit. The test mocks API, map style, sprite and fallback tile responses.

## Verification

```text
PROOF: REGIONS_BROWSER_TESTS=1 REGIONS_TEST_ORIGIN=http://127.0.0.1:4205 npx tsx --test src/pages/RegionsPage.browser.test.ts -> # pass 4
# fail 0
# skipped 0
# duration_ms 114449.911122
```

`npx tsc --noEmit` exited 0 in `frontend/`. The local Vite process was stopped after verification.

Implementation diff (`git diff --stat 63dd5645e 45f968cc4`):

```text
 .github/workflows/ci.yml                       | 29 ++++++++++++++++++++++++++
 frontend/src/pages/RegionsPage.browser.test.ts | 29 ++++++++++++++++++--------
 2 files changed, 49 insertions(+), 9 deletions(-)
```
