#!/bin/bash
set -euo pipefail
[[ "$1" =~ ^[0-9]+$ ]] || exit 65
pg=${BACKUP_BEACON_POSTGRES_CONTAINER:-meshcore-infra-timescaledb-1}
probe(){ docker exec -i "$pg" psql -XqAt -v ON_ERROR_STOP=1 -U meshcore -d meshcore -v generation="$1"; }
{
 echo "CREATE TEMP TABLE h (event_id bigint, observation_id uuid, observed_at timestamptz, receiver bytea, frame_digest bytea, packet_uid bytea); COPY h FROM stdin;"
 docker exec "$pg" psql -XqAt -v ON_ERROR_STOP=1 -U meshcore -d "${BEACON_PUBLIC_PROJECTION_DATABASE:-ukmesh2_beacon_projection}" -c "COPY (SELECT o.event_id,o.observation_id,o.observed_at,o.receiver,o.frame_digest,m.packet_uid FROM beacon_archive.observations o JOIN beacon_archive.messages m ON m.id=o.message_id) TO STDOUT"
 echo '\.'
 cat <<'SQL'
SET statement_timeout='600s';
SET lock_timeout='3s';
SET work_mem='160MB'; SET enable_nestloop=off; SET enable_mergejoin=off;
SET max_parallel_workers_per_gather=0;
ANALYZE h;
COPY (SELECT h.event_id FROM h JOIN mesh.packets p ON p.time=h.observed_at AND p.observation_id=h.observation_id AND p.packet_uid=h.packet_uid
WHERE p.time >= (SELECT min(observed_at) FROM h) AND p.time>=now()-interval '30 days' AND p.network='ukmesh' AND p.packet_type=5 AND p.is_private IS NOT TRUE AND p.visibility_ok IS TRUE
AND p.identity_version='wire-sha256-v1' AND lower(p.rx_node_id)=encode(h.receiver,'hex')
AND sha256(decode(trim(p.raw_hex),'hex'))=h.frame_digest
AND public.meshcore_path_is_valid(p.path_hashes,p.path_hash_size_bytes)
AND NOT public.meshcore_path_matches_private(p.network,p.rx_node_id,p.src_node_id,p.path_hashes,p.path_hash_size_bytes)
AND (SELECT beacon_public.privacy_ready()) AND (SELECT generation FROM ops.public_visibility_state WHERE singleton)= :generation) TO STDOUT;
SQL
} |probe "$1"
