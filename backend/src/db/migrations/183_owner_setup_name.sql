SET LOCAL lock_timeout = '3s';
ALTER TABLE IF EXISTS core.owner_account_nodes ADD COLUMN IF NOT EXISTS setup_name TEXT;
