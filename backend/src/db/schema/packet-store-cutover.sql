-- Executed only inside runPacketStore's locked, verified transaction.
-- A failure (including an unrecognised dependency) rolls the whole swap back.
-- Never run as a standalone migration or use CASCADE on the old hypertable.
DO $swap$
DECLARE
  saved_view record;
  capability record;
  job record;
  policy_id integer;
  cleanup_enabled boolean := false;
BEGIN
  IF current_setting('ukmesh.packet_store_verified', true) IS DISTINCT FROM pg_current_xact_id()::text
     OR (SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid() AND granted
       AND mode='ShareRowExclusiveLock' AND relation IN ('mesh.packets'::regclass,
         'packet_store.packets'::regclass,'packet_store.nodes'::regclass,
         'packet_store.topics'::regclass,'packet_store.bodies'::regclass)) <> 5 THEN
    RAISE EXCEPTION 'run the packet store tool to lock and verify every window first';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_class WHERE oid='mesh.packets'::regclass AND relkind='r'
                 AND relowner=current_user::regrole AND NOT relrowsecurity)
    OR EXISTS (SELECT FROM packet_store.cutover)
    OR EXISTS (SELECT FROM timescaledb_information.jobs
               WHERE hypertable_schema='packet_store' AND hypertable_name='packets')
    OR EXISTS (SELECT FROM pg_trigger WHERE tgrelid='mesh.packets'::regclass AND NOT tgisinternal
                 AND (tgname NOT IN ('packets_classify_privacy','packets_multibyte_path_fact') OR tgenabled <> 'O'))
    OR (SELECT count(*) FROM pg_trigger WHERE tgrelid='mesh.packets'::regclass AND NOT tgisinternal) <> 2
    OR EXISTS (SELECT FROM pg_attribute WHERE attrelid='mesh.packets'::regclass AND attacl IS NOT NULL)
  THEN RAISE EXCEPTION 'unexpected packet storage, policy, trigger, ownership or column privileges'; END IF;
  CREATE TEMP TABLE source_jobs ON COMMIT DROP AS
    SELECT * FROM timescaledb_information.jobs WHERE hypertable_schema='mesh' AND hypertable_name='packets';

  -- Save definitions before renaming the source. CREATE OR REPLACE rebinds
  -- existing view OIDs and preserves downstream dependencies and grants.
  CREATE TEMP TABLE packet_views ON COMMIT DROP AS
    SELECT DISTINCT v.oid::regclass::text AS name, pg_get_viewdef(v.oid) AS definition,
                    v.reloptions AS options
    FROM pg_depend d JOIN pg_rewrite rule ON rule.oid=d.objid JOIN pg_class v ON v.oid=rule.ev_class
    WHERE d.refobjid='mesh.packets'::regclass AND d.classid='pg_rewrite'::regclass
      AND v.relkind='v' AND v.relowner=current_user::regrole
      AND v.oid::regclass::text IN ('public.packets','core.node_identity_packets',
                                  'corescope_public.packets','beacon_public.packets');

  CREATE TEMP TABLE packet_grants ON COMMIT DROP AS
    SELECT grantee,privilege_type,is_grantable FROM pg_class c, LATERAL aclexplode(c.relacl)
     WHERE c.oid='mesh.packets'::regclass AND grantee<>c.relowner;

  ALTER TABLE mesh.packets RENAME TO packets_before_storage_switch;
  CREATE VIEW mesh.packets AS SELECT * FROM packet_store.read_packets;
  CREATE OR REPLACE VIEW mesh.packets_search AS SELECT * FROM packet_store.lookup_packets;
  ALTER VIEW mesh.packets ALTER COLUMN time SET DEFAULT now();
  ALTER VIEW mesh.packets ALTER COLUMN network SET DEFAULT 'ukmesh';
  ALTER VIEW mesh.packets ALTER COLUMN topic_prefix SET DEFAULT '';
  ALTER VIEW mesh.packets ALTER COLUMN is_private SET DEFAULT false;
  ALTER VIEW mesh.packets ALTER COLUMN visibility_ok SET DEFAULT true;
  -- As on the old hypertable, classification must precede path facts. Each
  -- trigger returns NEW to the next one. No secondary outbox/ledger writer.
  CREATE TRIGGER packets_classify_privacy INSTEAD OF INSERT ON mesh.packets
    FOR EACH ROW EXECUTE FUNCTION public.classify_packet_privacy();
  CREATE TRIGGER packets_multibyte_path_fact INSTEAD OF INSERT ON mesh.packets
    FOR EACH ROW EXECUTE FUNCTION public.persist_multibyte_path_fact();
  CREATE TRIGGER packets_store INSTEAD OF INSERT OR UPDATE OR DELETE ON mesh.packets
    FOR EACH ROW EXECUTE FUNCTION packet_store.write_packet();

  -- Discard any grants inherited from ALTER DEFAULT PRIVILEGES on views.
  FOR capability IN SELECT DISTINCT grantee FROM pg_class c, LATERAL aclexplode(c.relacl)
    WHERE c.oid='mesh.packets'::regclass AND grantee<>c.relowner
  LOOP
    EXECUTE format('REVOKE ALL ON mesh.packets FROM %s',
      CASE WHEN capability.grantee=0 THEN 'PUBLIC' ELSE capability.grantee::regrole::text END);
  END LOOP;
  FOR capability IN SELECT * FROM pg_temp.packet_grants LOOP
    IF capability.privilege_type NOT IN ('SELECT','INSERT','UPDATE','DELETE') THEN
      RAISE EXCEPTION 'unsupported packet privilege %', capability.privilege_type;
    END IF;
    EXECUTE format('GRANT %s ON mesh.packets TO %s %s', capability.privilege_type,
      CASE WHEN capability.grantee=0 THEN 'PUBLIC' ELSE capability.grantee::regrole::text END,
      CASE WHEN capability.is_grantable THEN 'WITH GRANT OPTION' ELSE '' END);
  END LOOP;
  FOR saved_view IN SELECT * FROM pg_temp.packet_views LOOP
    EXECUTE format('CREATE OR REPLACE VIEW %s %s AS %s',saved_view.name,
      CASE WHEN saved_view.options IS NULL THEN '' ELSE 'WITH ('||array_to_string(saved_view.options,',')||')' END,saved_view.definition);
  END LOOP;

  FOR job IN SELECT * FROM pg_temp.source_jobs LOOP
    -- The public job catalog does not expose the timezone of a custom fixed
    -- schedule. Do not guess its phase or copy a creation-time based policy.
    IF job.fixed_schedule OR job.owner <> current_user::regrole THEN
      RAISE EXCEPTION 'custom packet job % needs review', job.job_id;
    ELSIF job.proc_name='policy_compression' AND job.config ? 'compress_after'
        AND NOT (job.config ? 'compress_created_before') THEN
      policy_id:=public.add_compression_policy('packet_store.packets',
        (job.config->>'compress_after')::interval,schedule_interval=>job.schedule_interval);
    ELSIF job.proc_name='policy_retention' AND job.config->>'drop_after'='30 days'
        AND NOT (job.config ? 'drop_created_before') THEN
      policy_id:=public.add_retention_policy('packet_store.packets',interval '30 days',
        schedule_interval=>job.schedule_interval);
      cleanup_enabled:=job.scheduled;
    ELSE
      RAISE EXCEPTION 'unexpected packet job %',job.job_id;
    END IF;
    PERFORM public.alter_job(policy_id,scheduled=>job.scheduled,max_runtime=>job.max_runtime,
      max_retries=>job.max_retries,retry_period=>job.retry_period,
      config=>j.config || (job.config - 'hypertable_id'))
      FROM timescaledb_information.jobs j WHERE j.job_id=policy_id;
  END LOOP;
  PERFORM public.add_job('packet_store.expire_bodies',interval '5 minutes',scheduled=>cleanup_enabled);

  GRANT EXECUTE ON FUNCTION packet_store.find_node(text) TO meshcore_worker;
  GRANT SELECT, UPDATE (is_private, visibility_ok) ON packet_store.maintenance_packets TO meshcore_worker;

  -- Rebuilding a window after a deletion may have left an unused body. Purge
  -- such payloads before publishing. The locks still cover all references.
  DELETE FROM packet_store.bodies b WHERE NOT EXISTS
    (SELECT FROM packet_store.packets p WHERE p.body_id=b.id);
  DROP TABLE mesh.packets_before_storage_switch RESTRICT;
END $swap$;
