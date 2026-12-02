# UKMesh branch review, 2 December 2026

Base and both branch tips matched the public remote during review. The base was `origin/main` at `63dd5645e5a24c2552d2b1cb398c78eb9b99bfc2`. Counts use `git rev-list --count origin/main..<branch>`. Both branches descend directly from this base.

| Branch and reviewed tip | Commits | Lane review | Independent result | Verdict and reason |
| --- | ---: | --- | --- | --- |
| `burn/astra-ukmesh-regions-20261203` · `b3f92ae8d` | 2 | Present | Browser 2/4 on first run, 4/4 on repeat. Model 11/11. TypeScript passed. | **FAILS** — the correctly configured local suite gave intermittent timeouts. |
| `burn/astra-map-stale-20261203` · `a0ebe7130` | 2 | Present | 26/26 combined, 5/5 focused, TypeScript passed | **SAFE TO MERGE** — the tested helper has no production caller and leaves the policy decision open. |

## Regions browser regression

The full diff comprises `.github/workflows/ci.yml`, `frontend/src/pages/RegionsPage.browser.test.ts` and `docs/reviews/2026-12-02-astra-ukmesh-regions.md`.

With Node 22.22.2, npm 10.9.7, a fresh frontend `npm ci` and cached Playwright Chromium, I ran the same test entry point against local Vite sessions on port 4205. The test gate was enabled throughout.

| Revision | Vite build target | Passed | Failed | Skipped |
| --- | --- | ---: | ---: | ---: |
| Base | Unset | 0 | 4 | 0 |
| Base | `public-website` | 4 | 0 | 0 |
| Regions tip, first run | `public-website` | 2 | 2 | 0 |
| Base, with exact Regions-tip test file | `public-website` | 3 | 1 | 0 |
| Regions tip, repeat | `public-website` | 4 | 0 | 0 |

On the default target, style reload and sprite retry each timed out after 60 seconds waiting for the Regions canvas. HTTP 503 and unavailable WebGL each timed out after 60 seconds waiting for the map alert. `frontend/src/main.tsx` selects the dashboard on localhost with the target and app hostname unset. The public target mounts the router that owns this page.

The first Regions-tip run timed out on the new 30-second heading assertion in the style-reload case and on the existing 60-second alert assertion in the HTTP 503 case. On the base product tree, a byte-identical copy of the branch suite (Git blob `fe2894fe7`) ran from `frontend/.review-regions-parity.test.ts`. Style reload failed there too, this time waiting 60 seconds for the canvas after finding the heading. HTTP 503 passed on that control. Neither assertion failure reproduced identically on base with the public target. The four default-target failures above have a verified configuration cause. Local scheduling or rendering delays may contribute to the public-target timeouts, but the cause is unproven.

The branch adds a page-heading assertion and checks that MapLibre loaded the named sprite after retry. I compared the embedded PNGs directly. The base IDAT checksum is invalid and the replacement checksum is valid. The job starts loopback Vite, sets the test gate explicitly and runs on push and pull request. The 11 Regions model tests and the frontend TypeScript check passed locally. The browser job at this tip passed on GitHub. [Regions browser CI job](https://github.com/gadgethd/ukmesh/actions/runs/46949623793/job/143706967907)

Commands ran from `frontend/`, with Vite and the suite in separate shells.

```sh
./node_modules/.bin/vite --host 127.0.0.1 --port 4205 --strictPort
# For the public-target runs, prefix the Vite command with VITE_BUILD_TARGET=public-website.
REGIONS_BROWSER_TESTS=1 REGIONS_TEST_ORIGIN=http://127.0.0.1:4205 npx --no-install tsx --test src/pages/RegionsPage.browser.test.ts
npx --no-install tsx --test src/pages/regionsModel.test.ts
npx --no-install tsc --noEmit
```

## All-stale map cells

The full diff comprises `frontend/src/components/Map/geojsonBuilders.ts`, `frontend/src/components/Map/collapseAllStaleCells.test.ts` and `docs/reviews/2026-12-02-astra-map-stale.md`.

A separate probe on the base passed 20-day-old synthetic nodes to `buildNodeGeoJSON` at a fixed clock. It returned 113 stale points for the eyrie fixture and 21 for MeshCore_Pulse_V2. This agrees with the backend predicate in `backend/src/nodes/mapSuppressions.ts`, where suppression requires a fresh same-network neighbour. The WebSocket supplement also permits recent packet endpoints through the age/suppression filter while retaining coordinate, privacy, role and scope predicates in `backend/src/db/index.ts`. The fixtures establish how stacking happens. Their counts are historical examples.

At the branch tip the builder still returns its original features. `git grep -n collapseAllStaleCells` over frontend source finds the definition and the test file. The helper handles mixed cells, tied timestamps and excluded markers without changing its input. Applying the lane's proposed one-line edit later would change the shared MapLibre nodes source, including the dashboard map in `frontend/src/App.tsx`. Ben's choice between suppression and a name flag remains open.

The combined run includes the five focused cases. Commands ran from the repository root with a temporary backend dependency link.

```sh
TSX_DISABLE_CACHE=1 /home/ben/ukmesh-src/frontend/node_modules/.bin/tsx --test frontend/src/components/Map/collapseAllStaleCells.test.ts
TSX_DISABLE_CACHE=1 frontend/node_modules/.bin/tsx --test backend/src/nodes/mapSuppressions.test.ts frontend/src/hooks/useNodes.test.ts frontend/src/components/Map/collapseAllStaleCells.test.ts
(cd frontend && ./node_modules/.bin/tsc --noEmit)
```

Both complete diffs passed `git diff --check`. Review found no added credentials, live configuration or database writes, weakened assertions, silent application error handlers, or changes outside the two lane briefs. Test fixtures and local dependency paths account for the new test data and filesystem references.
