# UKMesh merge precheck · 2 December 2026

All five published Astra branches merge cleanly onto `origin/main` at `63dd5645e5a24c2552d2b1cb398c78eb9b99bfc2`, individually and cumulatively. Their changed paths are disjoint. Land the two CI branches first so later PRs exercise the revised tests. The remaining order groups the map work with its browser coverage and leaves the operator runbook last.

| Order | Branch (between `burn/astra-` and `-20261203`) | Tip | Tree merged alone | Cumulative tree | Conflicts (alone / cumulative) |
|---|---|---|---|---|---|
| 1 | ukmesh-ci-flake | `276efe0b5` | `611913c57` | `611913c57` | 0 / 0 |
| 2 | ukmesh-regions | `b3f92ae8d` | `73f511647` | `f9989fe65` | 0 / 0 |
| 3 | map-stale | `a0ebe7130` | `153b5661b` | `815535933` | 0 / 0 |
| 4 | mesh-analytics-rl | `ee1941446` | `9ea957aeb` | `69110fe97` | 0 / 0 |
| 5 | cutover-runbook | `e785fdac3` | `079237d69` | `1488ed54d` | 0 / 0 |
| 6 (local candidate) | newuser | `dfdd2ee01` | `4405038e4` | `948a86023` | 0 / 0 |

The sixth tip was present locally only. Its worktree had pending edits. The simulation covers the committed tip. Recheck the published SHA before adding this branch to the queue.

## Reproduce the simulation

Inventory published refs with `git ls-remote --heads origin main 'burn/astra-*'` and local candidates with `git for-each-ref 'refs/heads/burn/astra-*'`. In an isolated clone with the commits available, pin `origin/main` to the base above and run the following with Git 2.43 or later. Each merge-tree command must exit 0. Each temporary commit records both parents so the next step sees the cumulative ancestry.

```sh
set -eu
parent=$(git rev-parse origin/main)
for tip in 276efe0b5 b3f92ae8d a0ebe7130 ee1941446 e785fdac3 dfdd2ee01; do
  git merge-tree --write-tree origin/main "$tip"
  tree=$(git merge-tree --write-tree "$parent" "$tip")
  echo "$tree"
  parent=$(git commit-tree "$tree" -p "$parent" -p "$tip" -m "simulate $tip")
done
git checkout --detach "$parent"
git diff --check origin/main HEAD
```

## Checks on the combined checkout

The six-tip tree passed `git diff --check`. The local sixth tip changes only the newuser shell scripts. The following checks used Node 22.22.2 and the local lane dependencies.

| Area | Command or check | Result |
|---|---|---|
| Map | `TSX_DISABLE_CACHE=1 frontend/node_modules/.bin/tsx --test backend/src/nodes/mapSuppressions.test.ts frontend/src/hooks/useNodes.test.ts frontend/src/components/Map/collapseAllStaleCells.test.ts` | 26 passed |
| Analytics | `python3 scripts/check-analytics-rate-limit.py` | OK for both nginx configs (static check) |
| Cutover | Checked the npm script target and parsed both command lines from the new runbook section with the real `parseConvergenceArgs`, substituting generation 123. | Script points to the convergence CLI. Both commands parsed with timeout 3600000 ms and the documented modes and generation. |
| Newuser | `bash scripts/test-newuser.sh` | Offline shell harness passed, including database routing, concurrency and rollback |
| Regions | In `frontend/`, started Vite with `VITE_BUILD_TARGET=public-website` on loopback. Ran `REGIONS_BROWSER_TESTS=1 REGIONS_TEST_ORIGIN=http://127.0.0.1:46335 node_modules/.bin/tsx --test src/pages/RegionsPage.browser.test.ts`. | 4 passed, 0 skipped in Chromium |
| Identity audit | In `backend/`, set `TEST_INGEST_DATABASE_URL` to a fresh loopback PostgreSQL 16 fixture and ran `node --import tsx --test src/db/identity-decryptions.audit.test.ts`. | 5 passed, 0 skipped. The fixture used tmpfs and was removed after the run. |

Across the three Node suites, 35 tests passed with zero failures or skips. The shell harness, static config checker and runbook checks also passed. This precheck covers the touched areas. Full repository CI remains a separate merge gate.
