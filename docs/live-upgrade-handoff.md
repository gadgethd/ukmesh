# Promote UKMesh DEV and upgrade the live site

Use [the migration walkthrough](runbook-migrate-ukmesh-1-to-2.md#current-main-to-ukmesh-dev)
for exact commands and stop conditions. Keep one protected release record
throughout. Keep credentials, raw backups and account details out of GitHub.

## Before merging

- [ ] Fetch both branches. Record the original main SHA, tested DEV SHA and
  actual deployed revisions separately. The baseline is 2.0.0 and UKMesh 2.5 uses 2.5.0.
  Confirm main is an ancestor of DEV and review the complete diff from live.
  For main `cd14ced1`, expect 172 unchanged SQL files plus 13 additions.
  Reconcile any other starting ledger before running migrations.
- [ ] Identify the live host, Compose project, overlays, proxy, persistent
  volumes, owner database layout, broker client IDs and current image
  digests. Capture the current flags, grants, scheduled jobs, packet table
  kind and rollback commands. Follow [operations](operations.md),
  [owner auth](runbook-owner-auth.md) and the [upgrade guide](upgrade-2.0.md).
- [ ] Prove [backup and restore](runbook-backup-restore.md) for both
  telemetry and owners. Rehearse on an isolated restore with outbound
  delivery blocked and its own broker. Measure downtime, disk, WAL, queue
  capacity and recovery. [DEV rehearsal](dev-migration-2.0.md) and
  [earlier timings](performance/storage-20270102.md) help estimate the work.
  Obtain the agreed window, rollback thresholds and release approval.
- [ ] Require green checks on the reviewed DEV commit. Open a PR from
  `ukmesh-dev` into `main`. Use a normal merge preserving both histories.
  If either tip moves, review and repeat affected gates. Follow repository
  protection rules. After merging, fetch main again and check the release
  commit against the saved values in Bash.

```bash
set -euo pipefail
git fetch origin main
release=$(git rev-parse origin/main)
git merge-base --is-ancestor "${base:?saved original main SHA}" "$release"
git merge-base --is-ancestor "${candidate:?reviewed DEV SHA}" "$release"
git diff --exit-code "$candidate" "$release" --
git diff --name-status "${live:?previous deployed source SHA}" "$release" -- 'backend/src/db/migrations/*.sql'
```

## Release and first maintenance window

- [ ] Check CI on the final SHA. Use the approved unused version tag on
  that SHA and the protected [signed release workflow](../.github/workflows/release.yml).
  Verify every deployed digest and companion pin per the
  [release runbook](runbook-release-rollback.md). Rehearse the final signed
  images before changing the live runtime. Keep previous images available.
- [ ] Preserve live routing and flags. Keep the ScotMesh credit and the
  existing live bridge setting. DEV keeps the bridge off. Do not import
  [DEV UI overlays](dev-ui-release.md), test accounts, keys or trials.
  Prepare [automatic signed signup](device-observers/production.md#automatic-signup-at-the-ukmesh-25-upgrade)
  with the dedicated website digest and manual fallback. Complete the
  [radio checks](device-observers/bench.md), reviewed upgrade and witnessed
  24-hour trial before activation. Once qualified, apply the automatic
  profile after migration and verify it before opening traffic. Leave the
  operator UI off. If qualification remains open, retain the fallback and
  record the activation blocker.
- [ ] Follow the walkthrough in order. Drain writers, preserve the MQTT
  session, verify a fresh recovery point, migrate twice and check the owner
  database and grants. Use the correct split or combined handoff. Keep
  exactly one consumer per client ID and avoid restarting Mosquitto.
  Leave the original packet table authoritative in this window.
- [ ] Complete [production verification](production-verification.md) and
  walkthrough section 5. Check owner access, privacy, packet continuity,
  queue recovery, sockets, website and companion routes. With the public
  projection enabled, test both proxy layers through the website.

```bash
set -euo pipefail
api="${SITE_ORIGIN:?approved website origin without trailing slash}/tools/corescope/api"
for path in health network-status mqtt/status perf audio-lab/buckets; do
  curl -fsS --max-time 30 "$api/$path" | jq -e 'type == "object" or type == "array"' >/dev/null
done
coverage=$(curl -fsS --max-time 30 "$api/config/client" | jq -r .clientRxCoverage)
case "$coverage" in
  true) curl -fsS --max-time 30 "$api/nodes/reported" | jq -e 'type == "object"' >/dev/null ;;
  false) test "$(curl -sS --max-time 30 -o /dev/null -w '%{http_code}' "$api/nodes/reported")" = 404 ;;
  *) echo 'Cannot determine the coverage setting' >&2; exit 1 ;;
esac
curl -fsS --max-time 30 --json '{"hex":"0200"}' "$api/decode" | jq -e . >/dev/null
curl -fsS --max-time 30 --json '{"prefixes":["aa"]}' "$api/paths/inspect" | jq -e . >/dev/null
curl -fsS --max-time 30 --json '{"hashes":["abc123"]}' "$api/packets/observations" | jq -e . >/dev/null
```

A disabled client coverage feature intentionally returns 404 for reported
nodes. Preserve that setting. For unexpected missing routes check the running CoreScope revision against the pinned
submodule and confirm the website image and companion origin mount include
the same release's proxy rules. A DEV site can have a separate gateway.
Do not edit the external projects.

## Recovery and storage

On failed checks keep traffic closed and follow the walkthrough's
[rollback procedure](runbook-migrate-ukmesh-1-to-2.md#6-roll-back-if-needed).
Record the chosen recovery point and any replay gap. If `mesh.packets` is
already a view, follow [stage-specific recovery](storage-migration.md#recovery-by-stage)
before changing images or data. Keep the original storage for recovery.

Schedule the [packet storage switch](storage-migration.md#upgrade-and-rehearsal)
for a separately approved second window. Report the PR, SHAs, CI and release
links, deployed digests, migration and owner checks, downtime, verification,
rollback readiness and remaining deferred work.
