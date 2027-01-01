#!/bin/bash
# Run as the same operator as nightly backups. Only public, authenticated
# Beacon messages enter this separate, non-serving history cache.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
exec 9>"${BEACON_HISTORY_LOCK:-$HOME/.ukmesh-beacon-history.lock}"
flock -n 9 || exit 0
pg=${BACKUP_BEACON_POSTGRES_CONTAINER:-meshcore-infra-timescaledb-1}
target(){ docker exec -i "$pg" psql -XqAt -v ON_ERROR_STOP=1 -U meshcore -d "${BEACON_PUBLIC_PROJECTION_DATABASE:-ukmesh2_beacon_projection}" "$@"; }
state=$(target -c 'SELECT s.generation,s.revision,a.revision FROM ukmesh_public.state s JOIN beacon_archive.policy a USING(registry_version) WHERE ready')
[[ "$state" =~ ^[0-9]+\|[0-9]+\|[0-9]+$ ]] || exit 1
IFS='|' read -r generation revision saved <<<"$state"
if [[ "$revision" != "$saved" ]]; then
  file=$(mktemp)
  trap 'rm -- "$file"' EXIT
  bash validate.sh "$generation" >"$file"
  bash restore-checked.sh "$generation" "$revision" "$file"
fi
target -v revision="$revision" <<'SQL'
BEGIN;
SET LOCAL statement_timeout='45s';
SET LOCAL lock_timeout='3s';
INSERT INTO beacon_archive.messages
SELECT * FROM ukmesh_public.messages WHERE id>(SELECT coalesce(max(id),0) FROM beacon_archive.messages)
ON CONFLICT DO NOTHING;
INSERT INTO beacon_archive.observations
SELECT o.event_id,o.observation_id,a.id,o.observed_at,o.iata,o.receiver,o.frame_digest
FROM ukmesh_public.observations o JOIN ukmesh_public.messages m ON m.id=o.message_id
JOIN beacon_archive.messages a ON a.packet_uid=m.packet_uid AND a.channel_id=m.channel_id AND a.content=m.content AND a.sender=m.sender AND a.beacon_hash=m.beacon_hash
WHERE o.event_id>(SELECT coalesce(max(event_id),0) FROM beacon_archive.observations)
ON CONFLICT DO NOTHING;
DELETE FROM beacon_archive.observations WHERE observed_at<now()-interval '30 days';
DELETE FROM beacon_archive.messages m WHERE NOT EXISTS(SELECT FROM beacon_archive.observations o WHERE m.id=o.message_id);
SELECT 1/count(*)::integer FROM ukmesh_public.state s JOIN beacon_archive.policy a USING(registry_version)
WHERE s.revision=:revision AND s.ready AND a.revision=s.revision;
COMMIT;
SQL
