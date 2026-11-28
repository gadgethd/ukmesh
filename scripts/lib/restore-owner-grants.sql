-- Rebuild only the owner portal grants in the disposable restore cluster.
GRANT USAGE ON SCHEMA core TO meshcore_owner;
GRANT SELECT, INSERT, UPDATE, DELETE ON core.owner_accounts, core.owner_account_nodes TO meshcore_owner;
DO $$
DECLARE target regclass;
BEGIN
  target := COALESCE(to_regclass('core.owner_sessions'), to_regclass('public.owner_sessions'));
  IF target IS NULL THEN RAISE EXCEPTION 'restored owner session table is missing'; END IF;
  EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON %s TO meshcore_owner', target);
END
$$;
