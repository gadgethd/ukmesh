# UKMesh #697 — all-stale map cells

**Reproduced at base `63dd5645e`.** The public marker builder emits 113 points for the synthetic eyrie cell and 21 for MeshCore_Pulse_V2. Calling the exported helper on each result returns zero. The counts and coordinates come from the October 27 report, section 1C. The tests use distinct synthetic keys aged 20 days, inside the public map window. They establish the mechanism. Actual keys, ages and current site counts were never queried.

## Evidence at base

- PR #172 (`5a3c9445a`) defines a fresh neighbour as at most seven days old. A node at least 14 days old qualifies for suppression only within 30 m of such a neighbour on the same network. An all-stale cell with no fresh neighbour yields zero suppression rows regardless of its size. See `backend/src/nodes/mapSuppressions.ts:15,87–110` and its refresh of map-visible identity rows at lines 127–144. The boot and periodic refresh calls are at `backend/src/index.ts:258,268`.
- The ordinary map query restricts coordinates, roles, privacy and effective last seen (28 days) at `backend/src/nodes/publicMap.ts:43–66`. The HTTP map endpoint calls the repository at `backend/src/api/routes/nodes.ts:168`; its SQL excludes suppressed IDs at `backend/src/repositories/nodes.ts:220–221`. Map name search supplements local results through this endpoint at `frontend/src/hooks/useNodeNameSearch.ts:22`.
- WebSocket initial state passes recent packets and messages to the map loader at `backend/src/ws/server.ts:275–278`. The supplement collects source/receiver IDs at `backend/src/ws/initialStateNodes.ts:16–28`. The OR clause in `backend/src/db/index.ts:688–698` lets these endpoints bypass the age and suppression checks while retaining base eligibility and scope. Ordinary 20-day-old members of the two synthetic cells already qualify without the supplement.
- The client indexes initial nodes by canonical ID at `frontend/src/hooks/useNodes.ts:255–265`; live updates and upserts are batched by ID at `frontend/src/hooks/useAppMessageHandler.ts:89–104`. Distinct keys at the same location remain distinct entries. `frontend/src/components/Map/geojsonBuilders.ts:115–124,147–174` applies presence and role filters, masks coordinates, and appends one point per eligible entry. The stale style starts after 14 days and rendering ends after 28 days (`mapConfig.ts:10–11`). `MapLibreMap.tsx:623–635` sends that feature collection to the nodes source.
- The spam analyzer loads logical messages from packet records (`backend/src/spam/repository.ts:91–112`), builds incidents and persists them (`backend/src/spam/analyzer.ts:166–182`, `repository.ts:314`). Its evidence concerns messages. The map queries consume node-map suppressions and never consult those message incidents.

## Decision reserved to Ben

| Option | Effect and tradeoff |
| --- | --- |
| Suppress stacked markers | Removes clutter. An all-stale stack disappears, including any genuine offline repeaters sharing that coordinate. A mixed or all-fresh stack shows one key, which can also hide legitimate co-sited devices. |
| Flag the displayed name | A display-only annotation could identify suspected stacking while preserving each key, its stored name and access to its history. Overlapping points still obscure each other, and a warning can mislabel legitimate repeaters. Wording and presentation need a separate decision. |

The helper groups visible public points within one map scope by latitude and longitude rounded independently to six decimals, consistent with the map's existing coordinate-key precision (`frontend/src/utils/pathing.ts:41–47`). Its cell boundaries differ from PR #172's radius. It uses the marker builder's existing stale bit. Singletons retain their marker; ties among the freshest members resolve to the lowest node ID. Hidden and privacy-masked markers bypass grouping.

If Ben selects suppression, the exact one-line replacement in `buildNodeGeoJSON` at `frontend/src/components/Map/geojsonBuilders.ts:174` is:

```diff
-  return { type: 'FeatureCollection', features };
+  return { type: 'FeatureCollection', features: collapseAllStaleCells(features) };
```

That edit would affect the public marker layer only. For a name flag, leave this line alone and implement the approved annotation separately. This branch exports the helper with test callers only.

## Proof

From the worktree root:

```sh
TSX_DISABLE_CACHE=1 /home/ben/ukmesh-src/frontend/node_modules/.bin/tsx --test frontend/src/components/Map/collapseAllStaleCells.test.ts
```

**PROOF** — focused command above → `# pass 5`, `# fail 0`. Coverage includes both reported cell sizes, the untouched marker builder, a mixed rounded cell, a neighbouring stale singleton, tie order, input immutability and excluded markers.

Additional checks used temporary worktree-local links to the installed frontend/backend dependencies:

```sh
TSX_DISABLE_CACHE=1 frontend/node_modules/.bin/tsx --test backend/src/nodes/mapSuppressions.test.ts frontend/src/hooks/useNodes.test.ts frontend/src/components/Map/collapseAllStaleCells.test.ts
(cd frontend && ./node_modules/.bin/tsc --noEmit)
```

26 passed, 0 failed. Frontend TypeScript exited 0. The dependency links were removed. `git diff --stat 63dd5645e..HEAD` covers the marker helper in `geojsonBuilders.ts`, its focused test, and this handoff.
