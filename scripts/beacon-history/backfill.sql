SET lock_timeout='4s';
SET statement_timeout='420s';
SET work_mem='72MB';
SET max_parallel_workers_per_gather=0;
ANALYZE accepted;
CREATE TEMP TABLE allowed AS
SELECT o.* FROM beacon_archive.observations o JOIN accepted USING(event_id)
WHERE observed_at>=now()-interval '30 days';
ANALYZE allowed;
CREATE INDEX ON allowed(message_id);
SET enable_nestloop=off;
BEGIN;
CREATE TEMP TABLE required AS
SELECT m.* FROM beacon_archive.messages m
 JOIN beacon_archive.channels old ON m.channel_id=old.id
 JOIN ukmesh_public.channels c ON c.id=old.id AND c.registry_id=old.registry_id AND c.key_fingerprint=old.key_fingerprint AND c.registry_version=old.registry_version
 JOIN (SELECT DISTINCT message_id FROM allowed) ids ON ids.message_id=m.id;
-- Reuse the original sequence numbers so historical arrivals do not generate live events.
CREATE INDEX ON allowed(observation_id);
CREATE INDEX ON required(channel_id,packet_uid);
ANALYZE required;
SET enable_nestloop=on;
-- Earlier passes can see a small prefix of old history before the recent window.
-- Replace only duplicate rows with identical content and all hearings revalidated.
DELETE FROM ukmesh_public.messages m USING required r WHERE r.channel_id=m.channel_id AND r.packet_uid=m.packet_uid
 AND m.id>r.id AND m.sender=r.sender AND m.content=r.content AND m.beacon_hash=r.beacon_hash
 AND NOT EXISTS (SELECT FROM ukmesh_public.observations o WHERE o.message_id=m.id
 AND NOT EXISTS(SELECT FROM allowed a WHERE a.message_id=r.id AND a.observation_id=o.observation_id));
INSERT INTO ukmesh_public.messages SELECT * FROM required ON CONFLICT DO NOTHING;
INSERT INTO ukmesh_public.observations
SELECT a.event_id,a.observation_id,current_m.id,a.observed_at,a.iata,a.receiver,a.frame_digest
FROM allowed a JOIN required m ON a.message_id=m.id
JOIN ukmesh_public.messages current_m ON current_m.channel_id=m.channel_id AND current_m.packet_uid=m.packet_uid
AND current_m.sender=m.sender AND current_m.content=m.content AND current_m.beacon_hash=m.beacon_hash
ON CONFLICT DO NOTHING;
SELECT count(*) AS checked_hearings FROM allowed;
SELECT singleton FROM ukmesh_public.state FOR UPDATE;
SELECT 1/(count(*)::int) FROM ukmesh_public.state s JOIN beacon_archive.policy a USING(registry_version)
WHERE s.ready AND s.generation=:generation AND s.revision=:revision;
UPDATE beacon_archive.policy SET revision=:revision;
COMMIT;
ANALYZE ukmesh_public.messages;
ANALYZE ukmesh_public.observations;
SELECT count(*),count(distinct channel_id) FROM ukmesh_public.messages;
