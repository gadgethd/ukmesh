-- Run once as the history job owner on an initialized public projection.
BEGIN;
CREATE SCHEMA beacon_archive;
REVOKE ALL ON SCHEMA beacon_archive FROM PUBLIC;
CREATE TABLE beacon_archive.policy AS
  SELECT registry_version, revision FROM ukmesh_public.state WHERE ready;
SELECT 1 / (count(*) = 1)::int FROM beacon_archive.policy;
CREATE TABLE beacon_archive.channels AS TABLE ukmesh_public.channels;
CREATE TABLE beacon_archive.messages AS TABLE ukmesh_public.messages WITH NO DATA;
CREATE TABLE beacon_archive.observations AS TABLE ukmesh_public.observations WITH NO DATA;
ALTER TABLE beacon_archive.messages ADD PRIMARY KEY (id);
CREATE UNIQUE INDEX saved_packet ON beacon_archive.messages(channel_id,packet_uid);
ALTER TABLE beacon_archive.observations ADD PRIMARY KEY (event_id);
CREATE UNIQUE INDEX saved_hearing ON beacon_archive.observations(observation_id);
CREATE INDEX archive_message ON beacon_archive.observations(message_id);
CREATE INDEX archive_observed ON beacon_archive.observations(observed_at);
COMMIT;
