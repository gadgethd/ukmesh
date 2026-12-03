
CREATE TABLE IF NOT EXISTS core.mqtt_enrollments (
  id uuid PRIMARY KEY,
  session_hash text NOT NULL UNIQUE,
  digest text NOT NULL,
  node_id text NOT NULL,
  mqtt_username text NOT NULL,
  additional boolean NOT NULL,
  state text NOT NULL DEFAULT 'challenge'
    CHECK (state IN ('challenge','queued','installed','delivered')),
  password_hash text,
  delivery_salt text,
  expires_at timestamptz NOT NULL,
  issued_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS mqtt_enrollments_expiry ON core.mqtt_enrollments(expires_at);
CREATE UNIQUE INDEX IF NOT EXISTS mqtt_enrollments_claim ON core.mqtt_enrollments(node_id)
  WHERE state <> 'challenge';
GRANT SELECT, INSERT, UPDATE, DELETE ON core.mqtt_enrollments TO meshcore_owner;
GRANT SELECT, INSERT ON core.owner_grant_audit TO meshcore_owner;
GRANT SELECT, INSERT, UPDATE ON core.owner_acl_artifacts TO meshcore_owner;
GRANT SELECT, UPDATE ON core.owner_acl_state TO meshcore_owner;
