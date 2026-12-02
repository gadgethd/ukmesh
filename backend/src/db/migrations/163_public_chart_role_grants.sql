-- Fresh installations need the same chart capabilities as an upgraded split-role backend.
SET LOCAL lock_timeout = '5s';
GRANT USAGE ON SCHEMA ops TO meshcore_api;
GRANT USAGE ON SCHEMA core TO meshcore_worker;

-- The HTTP role checks public policy before returning or publishing a snapshot.
GRANT SELECT (singleton, generation, updated_at) ON ops.public_visibility_state TO meshcore_api;
GRANT SELECT (singleton, visibility_generation) ON ops.packet_visibility_materialization_state TO meshcore_api;
GRANT SELECT (status) ON ops.privacy_rematerialization_queue TO meshcore_api;

-- The analytical worker reads the filtered chart sources and maintains derived facts.
GRANT SELECT ON core.node_identity_nodes, core.node_identity_aliases,
  mesh.packets, mesh.packet_paths, mesh.multibyte_path_facts, mesh.multibyte_path_fact_state
  TO meshcore_worker;
GRANT SELECT (singleton, generation) ON ops.public_visibility_state TO meshcore_worker;
GRANT SELECT (singleton, visibility_generation) ON ops.packet_visibility_materialization_state TO meshcore_worker;
GRANT SELECT (status, target, node_id, network) ON ops.privacy_rematerialization_queue TO meshcore_worker;
GRANT INSERT, UPDATE ON mesh.multibyte_path_facts, mesh.multibyte_path_fact_state TO meshcore_worker;
