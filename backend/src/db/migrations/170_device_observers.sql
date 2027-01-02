-- Run on the owner store as well when it lives in a separate database.
-- The old ACL renderer cannot see usb-proof, even if the UI is rolled back.
ALTER TABLE core.owner_accounts
  ADD COLUMN IF NOT EXISTS login_method text NOT NULL DEFAULT 'mqtt' CHECK (login_method IN ('mqtt','argon2id')),
  ADD COLUMN IF NOT EXISTS portal_verifier text,
  ADD COLUMN IF NOT EXISTS temporary_id uuid;
ALTER TABLE core.owner_account_nodes
  ADD COLUMN IF NOT EXISTS publishing_method text NOT NULL DEFAULT 'password'
    CHECK (publishing_method IN ('password','device','none'));

CREATE TABLE IF NOT EXISTS core.device_claims (
  id uuid PRIMARY KEY,
  session_hash text UNIQUE NOT NULL,
  digest text NOT NULL,
  origin text NOT NULL,
  node_id text NOT NULL CHECK (node_id ~ '^[0-9A-F]{64}$'),
  mqtt_username text NOT NULL,
  additional boolean NOT NULL,
  owner_session_hash text,
  iata text CHECK (iata ~ '^[A-Z]{3}$'),
  operation text NOT NULL CHECK (operation IN ('register','link','migrate')),
  expires_at timestamptz NOT NULL,
  proved_at timestamptz,
  delivered_at timestamptz,
  configured_at timestamptz,
  CHECK (operation='link' OR iata IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS device_claim_expiry ON core.device_claims(expires_at);
CREATE UNIQUE INDEX IF NOT EXISTS device_handle_reservation ON core.device_claims(mqtt_username) WHERE NOT additional;
CREATE INDEX IF NOT EXISTS device_claim_key ON core.device_claims(node_id);

CREATE TABLE IF NOT EXISTS core.device_observers (
  node_id text PRIMARY KEY CHECK (node_id ~ '^[0-9A-F]{64}$'),
  mqtt_username text NOT NULL,
  iata text CHECK (iata ~ '^[A-Z]{3}$'),
  state text NOT NULL DEFAULT 'registered'
    CHECK (state IN ('registered','probation','review','trusted','quarantined','revoked')),
  registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  activated_at timestamptz,
  authenticated_at timestamptz,
  session_id uuid,
  session_until timestamptz,
  last_sequence bigint NOT NULL DEFAULT 0,
  last_status_at timestamptz,
  first_rx_at timestamptz,
  last_rx_at timestamptz,
  next_check timestamptz,
  extend_through timestamptz,
  exception_until timestamptz,
  barrier_at timestamptz,
  trusted_at timestamptz,
  witness_at timestamptz,
  migration text CHECK (migration IN ('testing','barrier','signed','rollback')),
  previous_method text,
  revision integer NOT NULL DEFAULT 1,
  CHECK (activated_at IS NULL OR iata IS NOT NULL),
  FOREIGN KEY (mqtt_username,node_id) REFERENCES core.owner_account_nodes(mqtt_username,node_id)
);
-- A null deadline preserves every existing device. Temporary DEV grants
-- expire one hour after first proof, independent of later traffic and logins.
ALTER TABLE core.device_observers ADD COLUMN IF NOT EXISTS expires_at timestamptz;
CREATE INDEX IF NOT EXISTS observer_expiry ON core.device_observers(expires_at) WHERE expires_at IS NOT NULL;
-- Keep the daily capacity limit without retaining keys, grants or usernames.
CREATE TABLE IF NOT EXISTS core.device_registration_limits (
  registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  account_hash bytea NOT NULL CHECK (octet_length(account_hash)=32)
);
CREATE INDEX IF NOT EXISTS device_limit_expiry ON core.device_registration_limits(registered_at);
CREATE INDEX IF NOT EXISTS observer_check ON core.device_observers(next_check) WHERE next_check IS NOT NULL;
CREATE INDEX IF NOT EXISTS observer_owner ON core.device_observers(mqtt_username,registered_at);

CREATE TABLE IF NOT EXISTS core.device_tokens (
  digest text PRIMARY KEY,
  expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS device_token_expiry ON core.device_tokens(expires_at);

-- No payload, route, radio location, authentication token or decoded text.
CREATE TABLE IF NOT EXISTS core.device_receipts (
  network text NOT NULL CHECK (network = 'test'),
  packet_id bytea NOT NULL CHECK (octet_length(packet_id)=32),
  node_id text NOT NULL REFERENCES core.device_observers(node_id),
  received_at timestamptz NOT NULL,
  PRIMARY KEY (node_id, received_at, packet_id)
);
CREATE INDEX IF NOT EXISTS device_receipt_match ON core.device_receipts(network,packet_id,received_at);
CREATE INDEX IF NOT EXISTS device_receipt_expiry ON core.device_receipts(received_at);
CREATE TABLE IF NOT EXISTS core.device_witnesses (
  source text NOT NULL DEFAULT 'legacy' CHECK (source IN ('legacy','signed')),
  network text NOT NULL CHECK (network = 'test'),
  packet_id bytea NOT NULL CHECK (octet_length(packet_id)=32),
  node_id text NOT NULL,
  mqtt_username text NOT NULL,
  received_at timestamptz NOT NULL,
  PRIMARY KEY (network,packet_id,received_at,node_id)
);
CREATE INDEX IF NOT EXISTS device_witness_expiry ON core.device_witnesses(received_at);

CREATE TABLE IF NOT EXISTS core.device_windows (
  node_id text NOT NULL REFERENCES core.device_observers(node_id),
  start_at timestamptz NOT NULL,
  end_at timestamptz NOT NULL,
  assessed_at timestamptz NOT NULL,
  policy text NOT NULL,
  outcome text NOT NULL,
  totals jsonb NOT NULL,
  reasons text[] NOT NULL,
  PRIMARY KEY (node_id,end_at)
);
CREATE INDEX IF NOT EXISTS device_windows_expiry ON core.device_windows(assessed_at);

CREATE TABLE IF NOT EXISTS core.device_incidents (
  id uuid PRIMARY KEY,
  node_id text NOT NULL REFERENCES core.device_observers(node_id),
  category text NOT NULL,
  serious boolean NOT NULL,
  detected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  resolved_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS device_open_incident ON core.device_incidents(node_id, category) WHERE resolved_at IS NULL;
CREATE TABLE IF NOT EXISTS core.device_audit (
  id uuid PRIMARY KEY,
  node_id text NOT NULL,
  occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  actor text NOT NULL,
  action text NOT NULL,
  previous_state text,
  new_state text NOT NULL,
  reason text NOT NULL,
  request_id text UNIQUE,
  request_hash text
);
CREATE INDEX IF NOT EXISTS device_audit_history ON core.device_audit(node_id, occurred_at);
CREATE INDEX IF NOT EXISTS device_audit_expiry ON core.device_audit(occurred_at);

CREATE TABLE IF NOT EXISTS core.device_watermark (
  source text PRIMARY KEY CHECK (source IN ('legacy','signed')),
  complete_through timestamptz NOT NULL,
  stored bigint NOT NULL DEFAULT 0,
  lost_through timestamptz
);

-- New signed keys cannot acquire a second publisher through an old provisioning
-- client, including a stale configuration repair. Existing shared legacy rows
-- are not rewritten and remain ineligible for independent attribution.
CREATE OR REPLACE FUNCTION core.guard_device_grant() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext('device-grant:' || NEW.node_id));
  IF EXISTS (SELECT FROM core.device_observers d WHERE d.node_id=NEW.node_id AND
      (d.mqtt_username<>NEW.mqtt_username OR (NEW.publishing_method='password'
        AND d.migration IS DISTINCT FROM 'testing' AND d.migration IS DISTINCT FROM 'rollback'))) THEN
    RAISE EXCEPTION 'DEVICE_GRANT_RESERVED' USING ERRCODE='23505';
  END IF;
  IF (NEW.publishing_method<>'password' AND NEW.verification_method IS DISTINCT FROM 'usb-proof')
     OR (NEW.publishing_method='password' AND (NEW.verification_method='usb-proof'
       OR EXISTS (SELECT FROM core.owner_accounts a WHERE a.mqtt_username=NEW.mqtt_username AND a.login_method<>'mqtt'))) THEN
    RAISE EXCEPTION 'DEVICE_GRANT_METHOD' USING ERRCODE='23514';
  END IF;
  RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER protect_device_grant BEFORE INSERT OR UPDATE ON core.owner_account_nodes
  FOR EACH ROW EXECUTE FUNCTION core.guard_device_grant();

DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname='meshcore_owner') THEN
    GRANT SELECT, INSERT, UPDATE, DELETE ON core.device_claims, core.device_observers,
      core.device_tokens, core.device_receipts, core.device_witnesses, core.device_windows,
      core.device_incidents, core.device_audit, core.device_watermark, core.device_registration_limits TO meshcore_owner;
  END IF;
END $$;

-- Send only the obsolete lease identifier. The gateway also rechecks leases
-- on every publication and heartbeat in case notifications are interrupted.
CREATE OR REPLACE FUNCTION core.device_disconnect() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
  IF TG_TABLE_NAME='device_observers' THEN
    IF OLD.session_id IS NOT NULL AND OLD.session_id IS DISTINCT FROM NEW.session_id THEN
      PERFORM pg_notify('device_disconnect',OLD.session_id::text);
    END IF;
  ELSIF NEW.revoked_at IS NOT NULL THEN
    UPDATE core.device_observers SET session_id=NULL,session_until=NULL,state='revoked',next_check=NULL,
      revision=revision+1 WHERE node_id=NEW.node_id AND mqtt_username=NEW.mqtt_username;
  END IF;
  RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER device_session_closed AFTER UPDATE OF session_id ON core.device_observers
  FOR EACH ROW EXECUTE FUNCTION core.device_disconnect();
CREATE OR REPLACE TRIGGER device_grant_revoked AFTER UPDATE OF revoked_at ON core.owner_account_nodes
  FOR EACH ROW EXECUTE FUNCTION core.device_disconnect();

-- The first successful delivery fixes the portal verifier for this account.
-- Neither operator tools nor conventional account repairs can replace it.
CREATE OR REPLACE FUNCTION core.guard_device_login() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
  IF NEW.temporary_id IS DISTINCT FROM OLD.temporary_id OR NEW.login_method IS DISTINCT FROM OLD.login_method OR
     (OLD.portal_verifier IS NOT NULL AND NEW.portal_verifier IS DISTINCT FROM OLD.portal_verifier) OR
     (NEW.login_method <> 'argon2id' AND NEW.portal_verifier IS NOT NULL) THEN
    RAISE EXCEPTION 'IMMUTABLE_OWNER_LOGIN' USING ERRCODE='23514';
  END IF;
  RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER protect_device_login BEFORE UPDATE OF login_method,portal_verifier,temporary_id ON core.owner_accounts
  FOR EACH ROW EXECUTE FUNCTION core.guard_device_login();
