REVOKE ALL ON DATABASE :"owner_database" FROM PUBLIC;
REVOKE ALL ON DATABASE :"owner_database" FROM meshcore_api, meshcore_ingest,
  meshcore_worker, meshcore_owner, meshcore_migrate, meshcore_monitor;
GRANT CONNECT ON DATABASE :"owner_database" TO meshcore_owner, meshcore_migrate;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA core, public FROM meshcore_api, meshcore_ingest,
  meshcore_worker, meshcore_owner, meshcore_migrate, meshcore_monitor;
REVOKE ALL ON SCHEMA core, public FROM meshcore_api, meshcore_ingest,
  meshcore_worker, meshcore_owner, meshcore_migrate, meshcore_monitor;
GRANT USAGE ON SCHEMA core, public TO meshcore_owner;
GRANT USAGE, CREATE ON SCHEMA core, public TO meshcore_migrate;
GRANT SELECT, INSERT, UPDATE, DELETE ON core.owner_accounts, core.owner_account_nodes,
  core.mqtt_enrollments, core.mqtt_node_logins, core.owner_grant_audit, core.owner_acl_state,
  core.device_claims, core.device_observers, core.device_tokens, core.device_receipts, core.device_witnesses,
  core.device_windows, core.device_incidents, core.device_audit, core.device_watermark, core.device_registration_limits,
  core.owner_acl_artifacts, public.owner_sessions TO meshcore_owner;
ALTER ROLE meshcore_owner IN DATABASE :"owner_database" SET search_path = pg_catalog, core, public;
COMMIT;
