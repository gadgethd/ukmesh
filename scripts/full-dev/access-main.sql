\set ON_ERROR_STOP on
-- Operator bootstrap for the owned local cluster, after schema migrations.
-- Existing object/function owners and their security settings stay unchanged.
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

DO $roles$
DECLARE role_name text;
BEGIN
  FOREACH role_name IN ARRAY ARRAY['meshcore_api','meshcore_ingest',
    'meshcore_worker','meshcore_owner','meshcore_migrate','meshcore_monitor','corescope_ro'] LOOP
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=role_name) THEN
      EXECUTE format('CREATE ROLE %I LOGIN', role_name);
    END IF;
    EXECUTE format('ALTER ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS PASSWORD %L',
      role_name, 'local-full-dev-only');
  END LOOP;
  IF EXISTS (
    SELECT FROM pg_auth_members membership
    JOIN pg_roles member ON member.oid=membership.member
    JOIN pg_roles granted ON granted.oid=membership.roleid
    WHERE member.rolname IN ('meshcore_api','meshcore_ingest','meshcore_worker',
      'meshcore_owner','meshcore_migrate','meshcore_monitor','corescope_ro')
      AND NOT (member.rolname='meshcore_monitor' AND granted.rolname='pg_monitor')
  ) THEN RAISE EXCEPTION 'Unexpected local runtime role membership'; END IF;
END
$roles$;
GRANT pg_monitor TO meshcore_monitor WITH INHERIT TRUE;

-- Logins are cluster-wide. A target switch must withdraw access to previously
-- selected stores, including PUBLIC's default CONNECT, before granting this pair.
DO $databases$
DECLARE database_record record;
BEGIN
  FOR database_record IN SELECT oid, datname FROM pg_database LOOP
    IF database_record.datname NOT IN ('meshcore','meshcore_owner_auth','postgres','template0','template1') THEN
      IF database_record.datname !~ '^lean_(verify|fixture|1x|10x|soak|owner)_[a-z0-9_]{1,38}$'
        OR shobj_description(database_record.oid,'pg_database') IS DISTINCT FROM
          'ukmesh-owned-fixture:' || regexp_replace(database_record.datname,
            '^lean_(verify|fixture|1x|10x|soak|owner)_', '') THEN
        RAISE EXCEPTION 'Unexpected or unowned database in local UKMesh cluster';
      END IF;
    END IF;
    EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC, meshcore_api, meshcore_ingest, meshcore_worker, meshcore_owner, meshcore_migrate, meshcore_monitor, corescope_ro',
      database_record.datname);
  END LOOP;
END
$databases$;

REVOKE ALL ON DATABASE :"ukmesh_database" FROM PUBLIC;
REVOKE ALL ON DATABASE :"ukmesh_database" FROM meshcore_api, meshcore_ingest,
  meshcore_worker, meshcore_owner, meshcore_migrate, meshcore_monitor, corescope_ro;
GRANT CONNECT ON DATABASE :"ukmesh_database" TO meshcore_api, meshcore_ingest,
  meshcore_worker, meshcore_migrate, meshcore_monitor, corescope_ro;
-- Revocation is deliberately exhaustive; grants below are named allowlists.
REVOKE ALL ON ALL TABLES IN SCHEMA core, mesh, analytics, ops, archive, public
  FROM meshcore_api, meshcore_ingest, meshcore_worker, meshcore_owner, meshcore_migrate, meshcore_monitor;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA core, mesh, analytics, ops, archive, public
  FROM meshcore_api, meshcore_ingest, meshcore_worker, meshcore_owner, meshcore_migrate, meshcore_monitor;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON SCHEMA core, mesh, analytics, ops, archive, public
  FROM meshcore_api, meshcore_ingest, meshcore_worker, meshcore_owner, meshcore_migrate, meshcore_monitor;
GRANT USAGE, CREATE ON SCHEMA core, mesh, analytics, ops, archive, public TO meshcore_migrate;
