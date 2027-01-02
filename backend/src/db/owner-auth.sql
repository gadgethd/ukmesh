-- Owner-auth tables in their P1 home, the `core` namespace. This file is still
-- copied into the backend image and included in backups, so it must match the
-- schema the code queries rather than the pre-move public relations.
CREATE SCHEMA IF NOT EXISTS core;

CREATE TABLE IF NOT EXISTS core.owner_accounts (
  mqtt_username TEXT PRIMARY KEY,
  is_active     BOOLEAN NOT NULL DEFAULT TRUE,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS core.owner_account_nodes (
  mqtt_username TEXT NOT NULL REFERENCES core.owner_accounts(mqtt_username) ON DELETE CASCADE,
  node_id       TEXT NOT NULL,
  verification_method TEXT,
  verified_at   TIMESTAMPTZ,
  grant_id      TEXT,
  revoked_at    TIMESTAMPTZ,
  revocation_reason TEXT,
  grant_generation TEXT,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (mqtt_username, node_id)
);

ALTER TABLE IF EXISTS core.owner_account_nodes ADD COLUMN IF NOT EXISTS setup_name TEXT;
ALTER TABLE core.owner_account_nodes ADD COLUMN IF NOT EXISTS verification_method TEXT;
ALTER TABLE core.owner_account_nodes ADD COLUMN IF NOT EXISTS verified_at TIMESTAMPTZ;
ALTER TABLE core.owner_account_nodes ADD COLUMN IF NOT EXISTS grant_id TEXT;
ALTER TABLE core.owner_account_nodes ADD COLUMN IF NOT EXISTS revoked_at TIMESTAMPTZ;
ALTER TABLE core.owner_account_nodes ADD COLUMN IF NOT EXISTS revocation_reason TEXT;
ALTER TABLE core.owner_account_nodes ADD COLUMN IF NOT EXISTS grant_generation TEXT;
ALTER TABLE core.owner_account_nodes ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE INDEX IF NOT EXISTS owner_account_nodes_node_idx
  ON core.owner_account_nodes(node_id);

-- Broker observations are retained for incident review only. They are never
-- authorization evidence and must not be copied into core.owner_account_nodes.
CREATE TABLE IF NOT EXISTS core.mqtt_node_logins (
  mqtt_username     TEXT NOT NULL,
  node_id           TEXT NOT NULL,
  last_connected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (mqtt_username, node_id)
);

CREATE INDEX IF NOT EXISTS mqtt_node_logins_username_idx
  ON core.mqtt_node_logins(mqtt_username, last_connected_at DESC);

CREATE TABLE IF NOT EXISTS core.owner_grant_audit (
  event_id       TEXT PRIMARY KEY,
  mqtt_username  TEXT NOT NULL,
  node_id        TEXT NOT NULL,
  event_type     TEXT NOT NULL,
  source         TEXT NOT NULL,
  actor          TEXT NOT NULL,
  reason         TEXT,
  generation     TEXT,
  occurred_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  metadata       JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS owner_grant_audit_subject_idx
  ON core.owner_grant_audit(mqtt_username, node_id, occurred_at DESC);

CREATE TABLE IF NOT EXISTS core.owner_acl_state (
  singleton            BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  desired_generation   TEXT,
  rendered_generation  TEXT,
  applied_generation   TEXT,
  desired_at           TIMESTAMPTZ,
  rendered_at          TIMESTAMPTZ,
  applied_at           TIMESTAMPTZ,
  last_verified_at     TIMESTAMPTZ,
  last_error           TEXT,
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO core.owner_acl_state (singleton)
VALUES (TRUE)
ON CONFLICT (singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS core.owner_acl_artifacts (
  generation       TEXT PRIMARY KEY,
  renderer_version TEXT NOT NULL,
  mode             TEXT NOT NULL,
  content_sha256   TEXT NOT NULL,
  content          TEXT NOT NULL,
  semantic_json    JSONB NOT NULL,
  validation_json  JSONB NOT NULL,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  applied_at       TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS owner_sessions (
  session_id    TEXT PRIMARY KEY,
  mqtt_username TEXT NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  expires_at    TIMESTAMPTZ NOT NULL,
  revoked_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS owner_sessions_active_idx
  ON owner_sessions(mqtt_username, revoked_at, expires_at);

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

-- Shared account columns from migration 170. Apply the migration to this
-- database too before enabling any signed-device service.
ALTER TABLE core.owner_accounts
  ADD COLUMN IF NOT EXISTS login_method text NOT NULL DEFAULT 'mqtt' CHECK (login_method IN ('mqtt','argon2id')),
  ADD COLUMN IF NOT EXISTS portal_verifier text,
  ADD COLUMN IF NOT EXISTS temporary_id uuid;
ALTER TABLE core.owner_account_nodes
  ADD COLUMN IF NOT EXISTS publishing_method text NOT NULL DEFAULT 'password'
    CHECK (publishing_method IN ('password','device','none'));
