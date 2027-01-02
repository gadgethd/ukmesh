# UK Mesh DEV operator runbook

The [running DEV site](live-dev.md) accepts one-hour registrations. Its guided
installer, owner sessions and signed transport are enabled. Promotion, migration,
operator actions and new conventional credentials are disabled.

The following rehearsal commands use disposable credentials, databases,
networks and fixture traffic. Never aim the rehearsal at the running stack.
The 24-hour policy and migration procedures describe isolated qualification
work. They are unavailable in one-hour mode.

## Reproduce the local candidate

Use the checkout in [the baseline](baseline.md) plus the handover patch, or the
working tree from this handover. The patch is relative to the project root. Its
adjacent revision record gives the base commit, resulting Git tree ID and
SHA-256. The build uses Node 26, npm lockfiles in `backend` and `frontend`, the
Playwright Chromium revision for this checkout and a local Linux Docker daemon
with Compose. Install the locked dependencies with `npm ci` in both packages
on a clean machine. Use a clean shell without site or database overrides.

```sh
(cd backend && npm run typecheck && npm run typecheck:device && npm run contract:check && npm run build)
(cd frontend && npm run build:guided)
VITE_BUILD_TARGET=dev-website VITE_GUIDED_MCRS=true \
  node scripts/device-dev/verify-setup.mjs "$REVIEWED_SETUP" --stage
(cd frontend && npm run test:guided && npm run test:guided:browser)
(cd frontend && npm run test:guided:rollback)
bash scripts/device-dev/rehearse.sh
```

`REVIEWED_SETUP` is a **copy** of the release's `mcrs-firmware` directory.
The handover includes it in the built website. Keep that copy outside the
build output before rebuilding. The stage command checks the target, complete
catalogue, per-board size, SHA-256, embedded app, partition sector and licence,
installs the revision first and publishes the manifest last. Its only output
is under `frontend/glass/guided-dist`. Check a copy without writing by omitting
`--stage`. `build:glass` without the opt-in still builds the previous DEV site
in `frontend/glass/dist`. The two outputs can be retained independently.

The rehearsal starts new TimescaleDB 16, Redis and Mosquitto containers, binds
only ephemeral loopback ports, injects newly generated credentials and runs the
existing owner tests, signed observer integration tests and full browser
journey. Test database endpoints from the caller are discarded. The image
digests in [rehearse.sh](../../scripts/device-dev/rehearse.sh) must be present
locally. For screenshots, set `GUIDED_EVIDENCE` to an existing absolute empty
directory before the tests. It must never contain real observations or secrets.
With the same setting, run `(cd frontend && npm run test:guided:gallery)`
after the browser suite and rehearsal. Open `index.html` in the evidence
directory for the paired mobile, desktop, 4K and original captures.

To include both owner database layouts and the compiled gateway restart trial,
supply a **local candidate** backend image with Node 26, production dependencies,
`dist` and its migration and HTML assets under `/app`. The repository's
`Dockerfile.backend` defines that runtime. The rehearsal also requires OpenSSL 3 on the host, the
PostgreSQL 16 and Nginx images pinned in
[relayLifecycle.mjs](../../backend/test/relayLifecycle.mjs) and the local
`postgres:16-bookworm` tag used by the restore test.

```sh
DEVICE_BACKEND_IMAGE="$LOCAL_CANDIDATE" bash scripts/device-dev/rehearse.sh
bash scripts/test-dev-stack.sh
bash scripts/test-newuser.sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest docker/test_mosquitto_reloader.py
(cd frontend && npm run test:glass && npm run test:glass:browser)
```

The browser journey intercepts the DEV origin. It uses Web Serial and ESP
fixtures, the real API and session middleware, a real disposable broker, a
private owner store and a distinct public packet store. The Nginx trial
generates a short-lived test CA, a valid leaf and an expired leaf in a
private temporary directory. A local TLS listener forwards to the staged DEV
proxy. A Node WebSocket client connects to a literal loopback address with
the DEV server name, scoped CA and certificate verification enabled. It tests
the wrong name, expiry and an unknown CA before any MQTT CONNECT. The
fixture removes the certificate files with its own disposable project.
The host trust store and DNS stay untouched. This cannot qualify the live
certificate or the device's TLS stack. Avoid enabling traces, HAR, screenshots
of revealed fields, request body logging or verbose USB debugging.

## Check the actual MCRS wire format

For an optional host interoperability test, set `CLEAN_MERGE` to the exact
reviewed checkout. Use the Rust stable host toolchain and a pre-populated
dependency cache. Work only on a fresh export. No radio, broker or network is
involved. A binary pipe carries ephemeral test frames into the Node verifier.
Do not run the example directly or save its output.

```sh
(
  set -eu
  test "$(git -C "$CLEAN_MERGE" rev-parse HEAD)" = e2776a2d82c20020f88039992e82c32798ff8e51
  temp=$(mktemp -d)
  git -C "$CLEAN_MERGE" archive HEAD | tar -xf - -C "$temp"
  mkdir -p "$temp/repeater/examples"
  cp scripts/device-dev/observer_fixture.rs "$temp/repeater/examples/"
  (cd "$temp" && CARGO_TARGET_DIR="$temp/target" cargo build --offline --locked \
    --package mcrs-repeater --features mqtt --example observer_fixture)
  (cd backend && MCRS_HOST_FIXTURE="$temp/target/debug/examples/observer_fixture" npm run test:device:interop)
  (cd "$temp" && cargo clean --target-dir "$temp/target")
)
```

## Controls and topology

All switches default off. Backend and gateway switches require both
`UKMESH_DEVICE_ENV=dev` and `UKMESH_DEVICE_ORIGIN=https://dev.ukmesh.com`.
A spelling or origin mismatch keeps them off. Read settings on process start.
The UI takes its setting at build time.

| Switch | Behaviour |
| --- | --- |
| `VITE_GUIDED_MCRS=true` | Requires the DEV website, site `dev`, network `test` and expected DEV MQTT URL. The runtime route also checks the site. |
| `UKMESH_DEVICE_REGISTRATION=true` | Allows new claims, additional devices and delivery. The overlay also enables the reloader's read-only username inventory. Turn off to stop new work while preserving existing sessions, signed reporting and owner verification. Finish pending deliveries before a planned stop. |
| `UKMESH_DEVICE_TEMPORARY=true` | The DEV Compose overlay defaults to this policy. Expire each new USB grant after exactly one hour, prevent approval and migration, and erase the temporary account when it has no grants. The deadline persists across restarts. The running deployment sets this explicitly. Only a separate isolated qualification fixture should opt out. |
| `UKMESH_DEVICE_MQTT=true` | Starts signed admission and the private connector. Use the `signed` profile. Leave `MQTT_SELF_ENROLLMENT=false` on both backend and reloader. |
| `UKMESH_DEVICE_PROMOTION=true` | Allows qualification, operator approval and completion of a continuity cutover. While off, candidates remain private. Existing approvals still function. |
| `UKMESH_DEVICE_OPERATOR=true` | Enables the authenticated local backend page and its own API. |
| `UKMESH_DEVICE_MIGRATION=true` | Enables an explicit single-key rehearsal for a signed-in existing owner. Use the same value in backend and gateway. |
| Compose profile `updates` | Runs isolated stable-release discovery. Its absence leaves setup available. |

The optional [overlay](../../scripts/device-dev/compose.yml) targets a **new
isolated copy** of the enrolment DEV layout with `site`, `backend` (combined),
`migrate`, `reloader` and `db`. The managed multi-service project has different
networks and roles. Do not apply the overlay to that project. Prepare any
isolated copy under a new project name with different host ports, empty
volumes and a reviewed non-overlapping subnet. Check the merged configuration
offline. Preserve a private default network between the existing services.
The stack's legacy listener, scope checks, provisioning and `/mqtt` stay in
place. There is no unrestricted broker bridge.

1. Set `DEVICE_SOURCE` to this checkout, `DEVICE_SITE` to the staged DEV
   build and `DEVICE_STATE` to a new private directory, using absolute paths.
   Use separately built local `DEVICE_BACKEND_IMAGE` and
   `DEVICE_RELOADER_IMAGE` candidates. Keep secrets and state out of the
   source, build context, screenshots and handover.
2. Create new secret files with
   `node scripts/device-dev/secrets.mjs "$DEVICE_STATE/relay"`. This requires
   an unused path. Only the hashed password file goes to Mosquitto. The
   gateway and connector have separate broker logins and a shared envelope
   authentication key. Put **only** the isolated `OWNER_DATABASE_URL` with
   the `meshcore_owner` role in `$DEVICE_STATE/owner.env`. Make the secret
   files readable by the service UID 1000 only, and prepare an empty writable
   `$DEVICE_STATE/updates` for that UID. Never reuse a conventional password
   file. The proxy UID, gateway UID and Mosquitto UID must retain their
   respective read permissions.
3. Use `node scripts/device-dev/stage-proxy.mjs "$COPIED_NGINX_CONFIG" "$DEVICE_STATE/nginx.conf"`
   on a copy of the recognised DEV site config. It refuses an existing output.
   Inspect the include, real client IP map, resolver, Upgrade map and original
   `/mqtt` stanza. The generated `$dev_observer_access` filter suppresses
   request lines for registration and owner routes carrying public keys,
   including packet sharing and live queries. Apply the same map and
   conditional access log to the DEV virtual host at the outer ingress.
   Check both layers using a synthetic query marker and an ordinary page
   as a positive logging control. Validate with `nginx -t` in the isolated image. Only a
   trusted HTTPS terminator may set the forwarded scheme and client IP.
   `DEVICE_SITE_IP` defaults to `172.31.246.2` on `DEVICE_EDGE_SUBNET`
   `172.31.246.0/29`. If changed, update both values together. The gateway
   accepts the one proxy source. Expose no raw gateway, database, broker,
   metrics or operator port to the public.
4. Prepare backups before schema work. On an **empty disposable** standalone
   owner store, use `backend/src/db/owner-auth.sql` followed by
   `backend/src/db/migrations/170_device_observers.sql` in one transaction with
   stop-on-error, then the applicable role grants. On a consolidated store
   the normal ordered migrations include 170. Check the owner **and** main
   databases in split deployments. The owner connection must support a
   dedicated PostgreSQL LISTEN connection. Ordinary HTTP, ingest and worker
   roles do not need the private tables. Test sessions and ACL rendering
   under the real restricted role. Apply schema support before using the
   candidate backend, even with switches off.
5. Rehearse legacy access first, then the signed profile with registration and
   promotion closed. Verify separate gateway, relay, connector and both
   evidence watermarks. Enable registration only inside the test perimeter.
   Use operator review with promotion off until the boundary checks pass.
   Leave migration off except for the controlled test below. Confirm parent
   limits and private metrics before any extended test.

### Before enabling the guided flasher outside DEV

Check the flasher, owner portal, software notices and downloaded sign-in
details for DEV labels. Use the target site's name and endpoints. Test a
non-temporary registration from USB proof through the first reception and
confirm that the flasher and portal show no one-hour test or deletion
messages. Keep expiry warnings wherever the server issues a temporary grant.

## One-hour DEV policy

Use the [live DEV record](live-dev.md) for the deployed revision, smoke checks
and rollback. Before enabling a new instance, verify that its owner-store
role can delete expired registrations, USB grant audit rows and sessions.
The standard append-only grants alone are insufficient for this temporary
environment. Keep broader production roles unchanged. The disposable
restore test checks cleanup under the DEV owner role in both layouts.

The repeater's public key identifies its registration. Reflashing with the
same key, changing the name or proving ownership again preserves the original
deadline. For a fresh-account test, sign out and use an unlinked key or wait
for the original registration to expire. Check the public key after booting
MCRS. Switching firmware alone does not guarantee a new identity.

When registration is paused, keep the backend running in DEV mode to
finish deletion. The expiry worker runs on startup and every second. It
does not depend on the broker, browser, next assessment, an operator or
further traffic. Recovering from downtime deletes overdue rows as the
worker resumes. Access checks use the stored deadline independently.
The signed gateway closes a connected device at the deadline. Time limits
do not erase a password file or settings on hardware outside the service.

The owner API excludes unapproved observers from saved alerts, delivery history
and packet sharing. On a mixed account, eligible legacy observers can still
use those settings. This avoids persisting a temporary grant in the main
store. Daily rate limits keep only a keyed account digest and timestamp for
24 hours. The maintenance pass runs once a minute.

The flasher and owner portal display the same deadline to the second. If the
short-lived setup transaction ends first, use the portal to check the
remaining time. At expiry, an open page offers a fresh USB registration.
An expired cookie can cause one unauthorised response while the browser
clears it. The flasher retries only the read-only options request.

## What to expect at the bench

Use a secure desktop Web Serial context. Identify the exact model by its
printing, attach the correct antenna with power disconnected and back up first.
The V4 has 16 MB. The V3 and Wireless Stick Lite V3 each have 8 MB. A blank
8 MB board does not expose a reliable product label in the boot ROM. Check
the physical printing before a destructive flash. The wizard also checks
existing identifiable MCRS images and the running model after boot.

- New profiles clear saved Wi-Fi and MQTT slot 1. If other active slots could
  start sending on the new network, review those manually before continuing.
  The UK profile uses `869.618,62.5,8,8`, 14 dBm, duty setting 10, repeat on and
  Wi-Fi Telnet off. Power saving disables boosted receive gain. Optional
  routing scope and reporting area are distinct. Leaving location out keeps an
  existing pin. Never infer an exact address from a pin.
- Choose the same board again after boot and at each USB approval. A different
  full key or model stops the operation. A lost acknowledgement or uncertain
  activation calls for a read-only check. Do not retry a destructive operation
  blindly. With a failed Wi-Fi check, try the connection again or explicitly
  correct just the network. Once Wi-Fi has an address, the flasher allows
  90 seconds for clock sync, including the firmware's 60-second NTP retry.
  An unsynchronised clock blocks signed login.
- At **Report to UK Mesh**, a proposed username is checked before applying
  settings. That check does not reserve the name or reload Mosquitto. The
  server checks again when issuing the challenge and accepting USB proof.
  An occupied or invalid name has a red outline, a warning icon and a
  linked explanation. An unavailable check offers a retry. Continue remains
  disabled until the name is available or the field is cleared. Leaving
  it blank requests a generated username. Signed-in owners reuse their account.
- Existing registration checks the reviewed build and identity without a new
  flash. If incompatible, choose manual setup or deliberately start a supported
  install after backup. The owner link path performs USB proof only. Never put
  a portal password into MQTT. A new signed device starts privately even on a
  trusted owner's account.
- USB signs a ten-minute, origin-, browser-, owner-, operation-, IATA- and
  full-key-bound transaction. A proved transaction has 40 minutes for delivery
  and configuration. A protected browser can finish **initial** delivery for
  that matching key if no password has yet been issued. Issuance commits a
  salted Argon2id verifier for the 24-character random secret before returning
  one no-store response. The database refuses changing a fixed verifier or
  login method. The download is plain text. Secure or remove the local copy
  after saving. If the password was issued and lost there is no remedy through
  the UI, API, operator panel or a new USB proof. Keep the claim assigned until any temporary deadline.
- Choosing UK Mesh reporting includes signed reporting in slot 1. For
  existing owners it starts automatically after USB proof. New owners save
  the one-time password first and select **Connect to UK Mesh**. A saved
  login can resume with **Register existing repeater**. Setup activates
  the grant and clears host, username, password and
  audience, writes device authentication, IATA and topic root, then sets the
  endpoint last and restarts reporting. Slots 2 and 3 are untouched. If the
  restart response is lost, verify slot 1 before considering a new setup.
- The endpoint is `wss://dev.ukmesh.com/mqtt-device` with audience
  `dev.ukmesh.com`. Exact topics are `meshcore-test/{IATA}/{PUBLIC_KEY}/packets`
  and `meshcore-test/{IATA}/{PUBLIC_KEY}/status` using the full uppercase key.
  The firmware creates its own signed login. The original conventional
  `wss://dev.ukmesh.com/mqtt` remains independent.

The gateway validates a binary MQTT 3.1.1 session before the private relay.
Device authentication and authorisation run in that separate service so the
complete CONNECT, including the Will and its flags, can be checked before
acceptance. Mosquitto's password and ACL plugins check the two service logins
and their opposing roles on the single internal topic. The broker has no
device-facing listener or in-process MCRS verifier. Routing around the gateway
would lose the signed-device controls.

A short firmware client ID never selects an owner or displaces another session.
Accepted token digests survive reconnects until expiry plus clock skew. A
connection may continue past token expiry. Reconnect with bounded backoff and a
freshly signed token after the clock advances. A failed heartbeat, lost
revocation listener or relay outage closes access. PostgreSQL leases refresh
every five seconds and expire after 15 seconds. The private relay allows only
the gateway to write and only the connector to read sealed deliveries.
Authorization, session, monotone sequence and receipt time are checked again.
No public client can submit a connector identity.

### Troubleshooting by milestone

| Symptom | Check |
| --- | --- |
| Registration unavailable | Verify DEV build and exact HTTPS origin, browser cookies, CSRF, switches, reloader inventory access, owner schema and clock. Wait for the rate-limit window if appropriate. |
| Claimed but unauthenticated | Verify area, slot 1 readback, Wi-Fi address, time, audience and TLS identity. Look at admission counters. Do not substitute broker credentials or weaken certificate checks. |
| Authenticated but offline | Look for a disconnect or rejected publication. Check proxy path, relay connection and session health. Historical sign-in does not mean connected. |
| Connected but no status | Check the live status schema, time and current session. Cached statuses and Last Wills cannot qualify the observer. |
| Status only, no RX | A quiet radio may legitimately wait. Check antenna and radio profile. TX, login and status do not start the clock. |
| No check at the scheduled time | Allow the final 30 seconds of matching, both ingestion watermarks and the five-minute worker interval. Inspect lag, unavailable stores, incomplete data and promotion policy. |
| Discovery unavailable | Keep the last verified snapshot and show its age. Never put a setup binary, guessed version or unreviewed release in the app slot. |

## Limits and monitoring

All configurable settings below use the `UKMESH_DEVICE_` prefix. Supply them
explicitly in the candidate service environment if overriding defaults. Apply
admission settings to the gateway and use consistent settings across services.

| Setting | Default |
| --- | --- |
| `STARTS_PER_HOUR` | 5 per IP |
| `OWNER_DAILY`, `OWNER_TOTAL`, `GLOBAL_DAILY` | 3 in 24 hours, 5 total, 50 in 24 hours |
| `CHALLENGE_SECONDS`, `WITNESS_DAYS` | 600 seconds, 7 days |
| `MAX_SESSIONS` | 128 gateway sockets, always one lease per full key |
| `KEY_PER_MINUTE`, `OWNER_PER_MINUTE` | 180 per key, 540 per owner |
| `EVIDENCE_ROWS` | 5,000,000 rows per source, including private receipts in the signed budget |

Additional limits include 30 upgrades per IP and 300 overall per minute, eight
simultaneous authentications, 4 KiB frames, 2 KiB publication bodies, 12 queued
frames per socket and 256 overall, 12,000 traffic operations per minute and a
2,048-entry legacy index buffer. These counters assume one gateway and one
combined DEV backend. Never scale this overlay horizontally without shared
limit accounting and ordered watermark coordination.

Read the existing private Prometheus registry and the gateway's local
`127.0.0.1:9091` metrics from their service namespaces. Use
`meshcore_device_events_total` grouped by `operation` and `outcome` for claims,
admission failures, refusals, trusted/private routing, worker results,
incidents and overflow. Use `meshcore_device_first_rx_seconds` for first RX
latency and `meshcore_device_health` for `sessions`, `probation`, `reviews`,
`incidents`, `lag` in seconds, `private_bytes`, `evidence_rows`, `legacy_queue`,
`legacy_connected` and `connector_connected`. Check normal legacy intake and
persistence counters alongside them. Alert on increasing loss or error counts,
a disconnected source, stale worker measurements or lag beyond two worker
periods. Never add usernames, keys, packet IDs, sessions, passwords or IPs as
metric labels.

## Verification decisions

The first eligible live RX starts registration's first 24-hour window. Before
that point the observer stays Registered. The worker checks every five
minutes. For each elapsed UTC boundary it waits for the matching allowance
and both watermarks, then materialises the last seven days or the time since
first RX, whichever is shorter. Earlier windows are processed first after
downtime. The v1 automatic policy requires all of the following.

- 100 distinct decoded RX IDs, with 30 corroborated within ±30 seconds on
  the same network, from at least two independent trusted owners and in six
  different elapsed-hour buckets.
- No unresolved serious incident, missing evidence, active extension or
  promotion hold. The same ID through different routes counts once. The
  earliest corroborated candidate receipt sets its hour. Self, same-owner,
  ambiguous, immature and subsequently restricted witnesses are excluded.
- Records before approval remain private. Only receipts strictly after the
  decision time can enter ordinary processing. A new approval can witness
  after seven days. Established legacy owners with reliable grants can
  witness immediately.

Quiet devices extend daily. After seven days, Review keeps daily assessments
running. A full store marks affected evidence incomplete. Once assessments
are materialised, receipts and witness records age out after seven days plus
the allowance. Window summaries, device audit events and resolved incidents
expire after 90 days. The worker deletes in batches. Its storage caps are
independent of cleanup. Do not discard open incidents or advance watermarks
by hand.

Use the local backend site's `/observer-verification` behind existing operator
authentication. The three internal operations live at
`/local-api/operator/observer-verification`, `/:key` and `/:key/action` relative
to that queue. They are absent from the public OpenAPI surface. Filter by age
in hours, IATA, open flags or state. Inspect counts, the elapsed-hour timeline,
independent owners, prior windows, incidents and the audit log. Keep those
details inside the operator boundary.

Every mutation requires the current revision, confirmation, a meaningful
non-sensitive reason, CSRF protection and an idempotency key. The mutation
limit is 30 requests per minute. A stale revision requires refreshing the
evidence. Reuse the same key only for the exact same retry. Avoid names, keys,
tokens, coordinates and credentials in notes.

| Decision | Effect |
| --- | --- |
| Approve | Explicit manual exception for an active probation/review device with RX, no unresolved serious flag and promotion on. Record the independent basis. |
| Extend / Reassess | Hold the next boundary private, or run the next due, watermarked boundary. No early automatic pass. |
| Resolve flag | Close a particular incident after investigation. Resolution alone cannot approve or restore. |
| Quarantine / Revoke | Close admission and the active lease, remove witness status and invalidate outstanding claims. Check the legacy barrier if a migration is in progress. |
| Restore | Explicit action only. Start a fresh private epoch at the next RX. Never restore a revoked grant through this control. |
| Allow extra | One audited exception to the account device limit, expiring after 24 hours. The global cap remains. |

Review repeated or copied streams, historic adverts, simultaneous receipts,
owner conflicts and implausible rate, location or route changes. Heuristics
are investigation signals. They do not establish physical RF reception,
location or unique hardware. Shared IPs and silence alone justify no action.
The candidate has no automatic statistical quarantine.

## One legacy key at a time

1. Record the authorised owner's key, existing slot 1 profile, public history
   and baseline ACL generation privately. Ensure the owner has the old broker
   credentials. Do not change the owner account. Require one active verified
   legacy assignment and the exact USB key.
2. With the migration switch enabled, sign in and use `/flash?mode=migrate`.
   Acknowledge replacement of slot 1. The private test accepts signed traffic
   but only the existing password grant can publish publicly. Confirm actual
   post-activation signed RX. A device using only slot 1 may pause its old
   reporting while the private test runs.
3. **Begin cutover** removes old write authority and disconnects the test
   lease. Wait until the latest ACL is rendered, applied, verified and free
   of the key. Independently check the old client is disconnected and old
   queued traffic has drained. Check for broader write grants. There must
   be no remaining legacy publisher for this key.
4. **Finish cutover** only after an operator positively confirms that drain.
   The backend compares the on-disk ACL digest with the current verified
   generation after the barrier. On mismatch keep the barrier in place.
   A successful continuity check keeps the same key, owner, historical data
   and legacy witness status. Verify exactly one public path with a new RX.
5. **Rollback** closes signed access and restores the prior verification
   method and password grant only on an eligible continuity rehearsal. Check
   the reconciled ACL and explicitly reinstall the saved old slot profile
   on the bench. No automatic fallback or bulk change occurs. A restriction
   breaks continuity. Resolve it separately and restore only into a new
   private observation period.

The automated cutover fixture supplies the verified ACL certificate and tests
missing, stale and matching evidence. It cannot certify a live broker drain.

## Firmware and update review

[The manifest](firmware.json) fixes the original base, TLS parent first and
USB parent second. The release uses the verified existing catalogue. To
rebuild in a clean DEV toolchain, review the two PR statuses and exact heads,
check the automatic merge tree and use
`python3 scripts/package-dev-mcrs-firmware.py "$CLEAN_MERGE" "$EMPTY_DEV_BUILD"`
on a disposable DEV build. Compare every byte count and digest with the pins.
A newly created merge can have a different revision even with the same tree.
Stop on any drift. Never point packaging at a mounted release.

The independent updates service reads the official stable
[release feed](https://github.com/neilalexander/mcrs/releases) on startup
and at London midnight. Failures retry after 1, 2, 4 and 8 minutes, bounded by
midnight. Only a fully checked snapshot replaces `updates/latest.json`
atomically. The prior snapshot remains during failure with a stale indication.
The empty `reviewedDigests` list is intentional. Do not pin any update until
an independent review has checked signing, TLS, flash layout, settings,
identity and all three boards. A future manifest pin must cover the exact
release commit, build, layout, models, sizes and per-image SHA-256 values in
the canonical order in [release.mjs](../../frontend/src/features/mcrs/release.mjs).
Both the browser and service enforce the review.

The USB updater compares stable version numbers, ignoring build metadata. It
checks the S3 security flags, board, size, partition table, redundant OTA
records and active image before writing the inactive app. It reads back the
whole new application and checks SHA-256 before committing a new selector
sector. Factory, previous app, identity and settings remain outside the write
targets. For an uncertain selector write, reconnect to verify the running
version, model and original key. Do not reapply a profile.

## Rollback and recovery

1. Stop new claims. Preserve the owner schema, login method enforcement,
   signed-only ACL exclusions, owner sessions, audit and validation backend.
   If trust is in doubt pause promotion. For a gateway fault disable signed
   MQTT at both ends and withdraw only its private listener. Verify the legacy
   path still ingests. Never direct a signed client to the password broker.
2. UI rollback is independent. The [local rollback test](../../frontend/test/guided.rollback.test.mjs)
   needs the baseline commit in local Git. It exports only tracked build
   inputs to a temporary directory, builds the old Glass site using the
   installed frontend toolchain and swaps intercepted resources in one
   Chromium context. A mismatched catalogue must abort before any image
   request. After restoring the pinned bytes, check the old three-board
   selector, then reopen the guided UI. Service workers are disabled in the
   fixture. Review any persistent cache and proxy policy separately.
   Keep immutable copies of both website outputs
   from the same source, the previous UI release and its matching firmware
   catalogue. Restore the previous DEV entry and assets together in the
   isolated copy. Retain revisioned images until existing readers finish.
   The baseline's mounted files take precedence over image labels. For a
   catalogue-only rollback, restore verified revision files and licence before
   the previous catalogue. The guided build rejects any mismatch with its
   compiled pins. Switch to the matching UI or keep flashing closed.
3. A single-key migration has its own rollback above. Do not roll back the
   application to a build which lacks publishing-method checks once a signed
   account exists. Verify active and revoked grants, password ACLs, applied
   hashes and absence of signed keys in broker grants after any recovery.
4. Follow the [backup and restore runbook](../runbook-backup-restore.md)
   for an authorised DEV copy. Include both databases if split, role grants,
   the independent ACL generation and artifact bytes, previous build and
   catalogue. Keep backups access controlled. Verify checksums before
   restore. The recorded [empty fixture backup](baseline.md) only establishes
   that the pre-change schema restores. It cannot recover a running service.
5. Restore into a **fresh, disconnected** database set first. Replay missing
   additive migrations and grants, retain all portal verifiers and tombstones,
   and check both database layouts with the restore fixture. Keep signed
   admission and promotion closed while reconciling any post-backup grants,
   revocations and credential generations. Treat lost receipt intervals as
   incomplete. Never reactivate a historical session or reuse an unverified
   password, trust decision, stale delivery transaction or replay cache. If
   the latest authoritative state cannot be recovered, keep affected accounts
   and devices closed for investigation.
6. Verify a conventional login and new legacy packet, restricted owner views,
   rejection of revoked credentials, no duplicate write authority and private
   handling of a new signed candidate. Reopen only the separately authorised
   DEV components. Production needs its own decision and rollout plan.
