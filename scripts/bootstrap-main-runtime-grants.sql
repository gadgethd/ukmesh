-- Apply to the migrated UKMesh analytics database as the object owner.
-- Use one transaction. This named application policy is shared with DEV.
GRANT USAGE ON SCHEMA core, mesh, analytics, ops, public TO meshcore_api, meshcore_worker;
GRANT USAGE ON SCHEMA core, mesh, ops, public TO meshcore_ingest;

-- Bind these role settings to this database. The worker stages a learning
-- generation in a temporary table before publication.
DO $scope$
DECLARE db_name text := current_database();
BEGIN
  EXECUTE format('GRANT TEMPORARY ON DATABASE %I TO meshcore_worker', db_name);
  EXECUTE format('ALTER ROLE meshcore_api IN DATABASE %I SET search_path = pg_catalog, core, mesh, analytics, ops, public', db_name);
  EXECUTE format('ALTER ROLE meshcore_ingest IN DATABASE %I SET search_path = pg_catalog, core, mesh, public', db_name);
  EXECUTE format('ALTER ROLE meshcore_worker IN DATABASE %I SET search_path = pg_catalog, core, mesh, analytics, ops, public, pg_temp', db_name);
END
$scope$;

-- API/repository reads and worker model/health inputs. View owners retain their
-- existing projection privileges; neither app role reads ops.node_privacy or
-- ops.channel_blocklist directly. Owner authentication lives in another DB.
GRANT SELECT ON
  core.nodes, core.node_counted_adverts, core.node_coverage,
  core.public_path_nodes, core.public_repeater_masks,
  core.node_identity_aliases, core.node_identity_match_evidence, core.node_identity_refresh_state,
  core.node_identity_nodes, core.node_identity_links, core.node_identity_packets,
  core.node_identity_sightings, core.node_identity_status_samples, core.node_identity_link_radio_reports,
  core.node_links, core.node_map_suppressions, core.node_name_history,
  core.node_neighbor_samples, core.node_status_samples, core.node_network_sightings,
  core.observer_region_observer_sightings, core.observer_region_packet_sightings,
  core.observer_registration_requests, core.observers, core.private_node_prefixes,
  core.owner_alert_rules, core.owner_alert_deliveries, core.owner_alert_delivery_attempts,
  core.owner_packet_share_rules, core.owner_packet_share_deliveries, core.owner_packet_share_delivery_history,
  core.owner_public_feed_nodes, core.owner_public_feed_settings,
  core.planned_node_publications, core.region_scope_members, core.region_scope_run,
  core.region_scope_stats, core.region_scope_unattributed, core.repeater_scope_status,
  mesh.packets, mesh.packets_search, mesh.packet_alias_keys, mesh.packet_paths, mesh.packet_decryptions,
  mesh.packet_daily_stats, mesh.packet_hourly_stats,
  mesh.multibyte_path_facts, mesh.multibyte_path_fact_state, mesh.message_tags,
  mesh.packet_forwarding_outbox,
  analytics.analysis_runs, analytics.analysis_workload_state, analytics.ml_model_versions,
  analytics.ml_model_variant_runs, analytics.ml_model_variant_packet_results,
  analytics.path_corridor_priors, analytics.path_edge_priors, analytics.path_model_calibration,
  analytics.path_motif_priors, analytics.path_position_prefix_priors,
  analytics.path_position_transition_priors, analytics.path_prefix_priors,
  analytics.path_slow_resolutions, analytics.path_transition_priors,
  analytics.spam_suspects, analytics.spam_message_incidents, analytics.spam_message_members,
  analytics.stats_chart_snapshots, analytics.stats_chart_snapshot_versions,
  analytics.decoded_multibyte_paths, analytics.visible_path_days,
  ops.frontend_error_events, ops.operational_check_results, ops.operator_audit_events,
  ops.packet_visibility_materialization_state, ops.privacy_rematerialization_queue,
  ops.public_visibility_state, ops.worker_health_current, ops.worker_health_snapshots,
  ops.planned_nodes, ops.planned_coverage_jobs, ops.planned_coverage_handles,
  ops.public_feed_deliveries, ops.link_job_commits, ops.link_rebuild_runs,
  public.ml_learner_state
TO meshcore_api, meshcore_worker;
GRANT SELECT ON core.owner_packet_share_destinations, mesh.socket_packet_retention TO meshcore_api;
GRANT SELECT (seq, observation_id, observed_at, socket_event_id, socket_event_ms)
  ON mesh.ingest_observation_ledger TO meshcore_api;
GRANT SELECT ON mesh.ingest_observation_ledger, mesh.ingest_observation_history,
  mesh.ingest_observation_ledger_coverage TO meshcore_worker;

-- These business writes run through the existing HTTP executor and still rely
-- on application actor/scope checks. API never inserts packet observations.
GRANT INSERT, UPDATE, DELETE ON
  core.node_map_suppressions, core.observer_registration_requests, core.observers,
  core.owner_alert_rules, core.owner_alert_deliveries, core.owner_alert_delivery_attempts,
  core.owner_packet_share_rules, core.owner_packet_share_deliveries,
  core.owner_public_feed_nodes, core.owner_public_feed_settings,
  core.planned_node_publications,
  analytics.spam_suspects, analytics.spam_message_incidents, analytics.spam_message_members,
  ops.planned_nodes, ops.planned_coverage_jobs, ops.planned_coverage_handles, ops.public_feed_deliveries
TO meshcore_api;
GRANT INSERT, UPDATE ON analytics.stats_chart_snapshots, analytics.stats_chart_snapshot_versions, analytics.path_slow_resolutions,
  ops.frontend_error_events, ops.ingest_rejections, ops.operator_audit_events TO meshcore_api;
GRANT SELECT ON ops.ingest_rejections TO meshcore_api;
-- The backend spam analyzer owns its lease lifecycle through the HTTP pool.
GRANT INSERT, UPDATE ON analytics.analysis_runs, analytics.analysis_workload_state TO meshcore_api;
GRANT SELECT, UPDATE, DELETE ON mesh.packet_forwarding_outbox TO meshcore_api;
GRANT UPDATE (last_predicted_online_at, last_path_evidence_at) ON core.nodes TO meshcore_api;
-- PostgreSQL requires an UPDATE privilege for SELECT FOR SHARE/UPDATE fences.
GRANT UPDATE (updated_at) ON ops.public_visibility_state TO meshcore_api;
GRANT USAGE ON SEQUENCE
  core.observer_registration_requests_id_seq, core.owner_alert_rules_id_seq,
  core.owner_alert_deliveries_id_seq, core.owner_alert_delivery_attempts_id_seq,
  core.owner_packet_share_deliveries_id_seq, ops.public_feed_deliveries_id_seq,
  ops.frontend_error_events_id_seq, ops.operator_audit_events_id_seq
TO meshcore_api;

-- Ingest SQL and invoker-security trigger followups: node history, privacy
-- prefixes/queues, observation tombstones and multibyte facts are real writes.
GRANT SELECT ON
  core.nodes, core.node_counted_adverts, core.node_coverage, core.node_status_samples,
  core.node_neighbor_samples, core.node_name_history, core.node_identity_aliases,
  core.node_identity_nodes, core.private_node_prefixes,
  core.node_network_sightings, core.observer_region_observer_sightings,
  core.observer_region_packet_sightings,
  core.owner_packet_share_rules, core.owner_public_feed_nodes, core.owner_public_feed_settings,
  mesh.packets, mesh.packets_search, mesh.packet_alias_keys, mesh.packet_paths, mesh.packet_daily_stats, mesh.packet_hourly_stats,
  mesh.ingest_observation_ledger, mesh.ingest_observation_tombstones,
  mesh.ingest_observation_archive, mesh.ingest_observation_ledger_coverage,
  mesh.multibyte_path_facts, mesh.packet_forwarding_outbox,
  ops.public_visibility_state, ops.packet_visibility_materialization_state,
  ops.privacy_rematerialization_queue
TO meshcore_ingest;
GRANT INSERT, UPDATE ON
  core.nodes, core.node_counted_adverts, core.node_coverage, core.node_name_history,
  core.node_status_samples, core.node_neighbor_samples, core.node_network_sightings,
  core.observer_region_observer_sightings, core.observer_region_packet_sightings,
  mesh.packets, mesh.packet_paths, mesh.packet_daily_stats, mesh.packet_hourly_stats,
  mesh.ingest_observation_ledger, mesh.ingest_observation_tombstones,
  mesh.multibyte_path_facts, mesh.packet_forwarding_outbox,
  ops.public_visibility_state, ops.privacy_rematerialization_queue
TO meshcore_ingest;
GRANT DELETE ON core.node_coverage TO meshcore_ingest;
GRANT INSERT, UPDATE, DELETE ON core.private_node_prefixes TO meshcore_ingest;
GRANT USAGE ON SEQUENCE mesh.ingest_observation_ledger_seq_seq,
  ops.privacy_rematerialization_queue_id_seq TO meshcore_ingest;

-- Shared worker role is the union of active worker capabilities, not ownership.
GRANT INSERT, UPDATE, DELETE ON
  core.node_identity_aliases, core.node_identity_match_evidence, core.node_identity_refresh_state,
  core.node_links, core.node_coverage, core.node_map_suppressions,
  core.node_network_sightings, core.observer_region_observer_sightings,
  core.region_scope_members, core.region_scope_run, core.region_scope_stats,
  core.region_scope_unattributed, core.repeater_scope_status, core.private_node_prefixes,
  analytics.analysis_runs, analytics.analysis_workload_state,
  analytics.path_corridor_priors, analytics.path_edge_priors, analytics.path_model_calibration,
  analytics.path_motif_priors, analytics.path_position_prefix_priors,
  analytics.path_position_transition_priors, analytics.path_prefix_priors,
  analytics.path_transition_priors, analytics.spam_message_incidents, analytics.spam_message_members,
  ops.public_visibility_state, ops.packet_visibility_materialization_state,
  ops.privacy_rematerialization_queue, ops.worker_health_current, ops.worker_health_snapshots,
  ops.link_job_commits, ops.link_rebuild_runs,
  core.owner_alert_rules, core.owner_alert_deliveries, core.owner_alert_delivery_attempts
TO meshcore_worker;
GRANT UPDATE, DELETE ON core.nodes TO meshcore_worker;
GRANT INSERT, UPDATE ON core.node_name_history,
  ops.operational_check_results, ops.maintenance_removed_records TO meshcore_worker;
-- Chart refresh uses the analytics pool (worker role) for bounded fact
-- backfill, coverage publication and the generation-fenced stored snapshot.
GRANT INSERT, UPDATE ON mesh.multibyte_path_facts, mesh.multibyte_path_fact_state,
  analytics.stats_chart_snapshots, analytics.stats_chart_snapshot_versions TO meshcore_worker;
GRANT UPDATE ON core.observer_registration_requests TO meshcore_worker;
GRANT UPDATE ON mesh.packets, mesh.packet_paths TO meshcore_worker;
-- Keep staged rows inaccessible. Restore the two narrow worker capabilities
-- only for databases where the verified compact cutover was committed.
DO $packet_maintenance$
BEGIN
  IF EXISTS (SELECT FROM packet_store.cutover) THEN
    GRANT EXECUTE ON FUNCTION packet_store.find_node(text) TO meshcore_worker;
    GRANT SELECT, UPDATE (is_private, visibility_ok) ON packet_store.maintenance_packets TO meshcore_worker;
  END IF;
END $packet_maintenance$;
GRANT DELETE ON ops.frontend_error_events, ops.operational_check_results,
  core.observer_region_packet_sightings, core.owner_packet_share_deliveries,
  ops.public_feed_deliveries, analytics.ml_model_variant_packet_results,
  mesh.packet_decryptions, core.observer_registration_requests, ops.operator_audit_events
TO meshcore_worker;
GRANT SELECT ON ops.maintenance_removed_records TO meshcore_worker;
GRANT USAGE ON SEQUENCE ops.privacy_rematerialization_queue_id_seq,
  ops.maintenance_removed_records_archive_id_seq,
  core.owner_alert_deliveries_id_seq, core.owner_alert_delivery_attempts_id_seq TO meshcore_worker;
