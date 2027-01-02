# Permanent signed registration

The public site keeps its existing manual registration route by default.
The optional build below is for qualification. It does not enable a live
service. The [physical checks](bench.md), a reviewed upgrade and a real
24-hour trial with independent witnesses are still outstanding. Keep DEV on
its own one-hour policy. Never transfer a DEV database, account, credential,
trial or verification decision to the permanent service.

## Local rehearsal

Use Node 26, the locked dependencies in both packages, Playwright Chromium
and the [local rehearsal prerequisites](runbook.md). Set
`REVIEWED_FIRMWARE` to a local copy of the [pinned catalogue](firmware.json).
The verifier checks the licence, revision, image size and digest, partition
table and application identity for all three boards. No firmware is fetched.

```sh
(
  cd frontend
  export VITE_BUILD_TARGET=public-website VITE_SITE=ukmesh
  export VITE_APP_HOSTNAME=www.ukmesh.com VITE_NETWORK=ukmesh
  export VITE_PUBLIC_GUIDED_MCRS=true
  unset VITE_GUIDED_MCRS VITE_DEV_MQTT_URL
  npm run build && npm run budget &&
    node ../scripts/device-dev/verify-setup.mjs "$REVIEWED_FIRMWARE" --stage-public &&
    node --test test/public-guided.browser.test.mjs
) && bash scripts/device-dev/rehearse.sh --public
```

The browser uses the public origin with intercepted requests. The disposable
rehearsal uses loopback services, fresh credentials and simulated USB.
The automatic assessment test advances receipt times and checks the decision
boundary. The browser journey also exercises operator approval, the owner
portal and the first public report. Neither test connects to a live radio.
To check the fallback, build with `VITE_PUBLIC_GUIDED_MCRS=false` and run the
same browser test against that artifact. Keep the separate Glass build,
examples, dated snapshots and DEV privacy page on DEV.

## Deployment boundaries

- The [app override](../../scripts/device-production/compose.yml) applies to
  `docker-compose.yml` plus the site's usual live override. Use a distinct
  reviewed `WEBSITE_IMAGE` built with those arguments and the same candidate
  revision for the API, `BACKEND_IMAGE`, ingest and gateway. The
  [inventory override](../../scripts/device-production/infra.yml) belongs to
  the project that already owns `mosquitto-reloader`. Supply the matching
  helper image. Keep conventional `MQTT_SELF_ENROLLMENT=false` everywhere.
- Use an absolute, fresh `SIGNED_STATE` outside the checkout. Run
  `node scripts/device-production/prepare.mjs "$REVIEWED_FIRMWARE" "$SIGNED_STATE"`
  once in staging. It prepares only the verified firmware and the website's
  Anubis policy. The extra rule matches exactly `/mqtt-device`.
  Provision fresh, separate relay credentials with
  `node scripts/device-dev/secrets.mjs "$SIGNED_STATE/relay"` as the runtime
  user. The gateway and connector each read their own file and the shared
  relay seal. The broker reads its password file. Keep these private files
  out of source control. The updates folder must be writable by UID 1000.
  Preserve the relay credentials on subsequent website releases.
- Take and verify an owner store backup before enabling the feature. Apply
  the regular owner schema and migrations including 170 and 183. Only on
  the designated permanent owner store, run
  [activate-network.sql](../../scripts/device-production/activate-network.sql)
  with migration rights and stop on any error. It accepts legacy grants and
  refuses to convert active trial data. The API, connector and gateway check
  the database network. Supply the dedicated owner role via
  `OWNER_DATABASE_URL` and keep ordinary ingestion on its existing roles.
- Confirm the private edge subnet is free, the website still uses its
  trusted proxy address and the upstream forwards the HTTPS indicator and
  the client address. Only the website proxy can reach the signed gateway
  with an accepted source address. No relay, gateway or update port is
  published. Verify certificate trust on a real board, host and MQTT
  WebSocket negotiation before opening signups.
- The signed endpoint is `wss://www.ukmesh.com/mqtt-device`. The token
  audience is `www.ukmesh.com`. The topic is
  `meshcore/{IATA}/{PUBLIC_KEY}/packets` with the matching status topic.
  Only the UK Mesh network can supply witnesses. The existing publisher
  broker, its ACL and other public feeds are independent of these signups.

## Controls and rollback

The application and inventory switches default to off. Enable the
`signed` Compose profile and set `UKMESH_DEVICE_MQTT=true` for the gateway,
API and ingest together when testing the isolated relay. Set
`UKMESH_DEVICE_REGISTRATION=true` on the API and inventory worker only when
all dependencies are ready. Build the website with
`VITE_PUBLIC_GUIDED_MCRS=true` to expose USB setup. Test a new
account, an occupied name, reconnection, owner login and private reception.
Check that existing observers remain connected. Operator review uses
`UKMESH_DEVICE_OPERATOR` on the protected backend. Automatic approval uses
`UKMESH_DEVICE_PROMOTION` on ingest. Keep approval off until the verification
trial has been reviewed. The migration rehearsal is disabled for this site.

For rollback, stop new registrations after any in-flight password delivery,
disable promotion and restore the previous website image and matching proxy
configuration. Keep the signed gateway and ingest path available for existing
radios if the issue is confined to the website. For a transport rollback
disable the signed transport across its services and stop the dedicated
gateway and relay before removing the profile. Preserve grants and private
evidence. Avoid reusing credentials on the legacy broker or dropping owner
tables. Check the manual registration path and legacy feed before closing the
incident.
