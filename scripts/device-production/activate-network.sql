-- Explicit provisioning step for the permanent UK Mesh owner store only.
-- Never retag a test receipt or transfer a DEV observer to the public network.
DO $$
BEGIN
  LOCK TABLE core.device_claims, core.device_observers, core.device_receipts,
    core.device_witnesses, core.device_watermark IN ACCESS EXCLUSIVE MODE;
  IF EXISTS (SELECT FROM pg_constraint WHERE conrelid='core.device_receipts'::regclass
             AND conname='device_receipts_ukmesh' AND convalidated) THEN
    RETURN;
  END IF;
  IF EXISTS (SELECT FROM core.device_claims) OR EXISTS (SELECT FROM core.device_observers)
     OR EXISTS (SELECT FROM core.device_receipts) OR EXISTS (SELECT FROM core.device_witnesses)
     OR EXISTS (SELECT FROM core.device_watermark) OR EXISTS (SELECT FROM core.owner_accounts WHERE temporary_id IS NOT NULL)
     OR EXISTS (SELECT FROM core.owner_account_nodes WHERE verification_method='usb-proof') THEN
    RAISE EXCEPTION 'Signed registration requires a fresh device store. Existing legacy owners may remain.';
  END IF;
  ALTER TABLE core.device_receipts DROP CONSTRAINT device_receipts_network_check,
    ADD CONSTRAINT device_receipts_ukmesh CHECK (network = 'ukmesh');
  ALTER TABLE core.device_witnesses DROP CONSTRAINT device_witnesses_network_check,
    ADD CONSTRAINT device_witnesses_ukmesh CHECK (network = 'ukmesh');
  ALTER TABLE core.device_observers ADD CONSTRAINT device_permanent CHECK (expires_at IS NULL);
  ALTER TABLE core.device_claims ADD CONSTRAINT device_site CHECK (origin = 'https://www.ukmesh.com');
END $$;
