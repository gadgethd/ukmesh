# Live DEV registration

Open [the guided flasher](https://dev.ukmesh.com/flash) or
[connect an existing repeater](https://dev.ukmesh.com/flash?mode=register).
The [owner portal](https://dev.ukmesh.com/login) shows the UTC deadline and
separates broker authentication, current status and receipt of a packet.

**Both real-time deletion tests passed.** One observer expired offline. The
other remained connected until the deadline. The gateway disconnected it
and refused a fresh signed login. The expiry worker recorded two removals,
leaving zero temporary observers, with 13 established owners and 16 verified
password-based grants unchanged.

## What expires

The first successful USB proof starts one hour for that observer, including
a link without device configuration. Each additional repeater gets its own
deadline. Signing in, proving the same key again or keeping MQTT connected
does not extend the hour. Closing the tab does not stop the clock.

The server issues a new account password **once**. It cannot be reset,
replaced or recovered. Save it when shown. Existing owners keep their login.
When the last temporary grant on a new account expires, the server deletes
its verifier, account and sessions. A new test after expiry requires USB proof
again. A repeater keeps its local settings. A downloaded password file remains
on the owner's computer.

The gateway closes the signed connection at the deadline. The database
checks the deadline on access and ingestion. On startup and every second
the backend removes expired observers, USB grants, enrolment transactions,
private receipts, signed witness entries, assessment history, incidents
and associated audit rows. A service outage can delay physical row deletion
until the worker restarts. Existing account grants and password-based
observers stay in place.

A keyed digest of the account name and a timestamp enforce the daily limit
for 24 hours, with a cleanup pass every minute. Replay protection retains
a login digest until its validity and clock tolerance have elapsed. These
records contain no device key, password, report or usable login.

## Deployment on 26 December 2026 UTC

| Item | Value |
| --- | --- |
| Scope | Only the `dev.ukmesh.com` virtual host and isolated `ukmesh-dev-enrollment` project. No production deployment, DNS or certificate change. |
| Checkout | `ukmesh-dev` based on `9e74c56cdffe1370900fab4d94a6070921014c7d`. The source identifiers below are Git trees of local changes. No commit or push. |
| Initial deployment and signed gateway | `269e25f4c75a9d8dd198d6b603cf73e1b43b320c`. The first registration and signed trial ran on this build. |
| Owner API | `2bca49f9e262a1837f561b8a871d38454b45f960`. Private observers cannot save alert rules or access deliveries and sharing settings in the main store. The gateway and expiry worker code are unchanged. |
| Guided site | `7813dcfdcb33fb775a57888ac0f289ff91eac9d2`. The flasher and portal show the exact same UTC deadline to the second and an expired state even if status polling has stopped. |
| Ingress | HTTPS on the DEV host reaches the existing site via loopback ports 3005 and 3015. `/mqtt-device` uses the separate signed gateway. `/mqtt` continues to serve existing credentials. |
| Storage | Migration `170_device_observers.sql` applied to `meshcore` and `meshcore_owner_auth`. The gateway has a dedicated restricted role. The original database, site and conventional broker remained in place. |
| Policy | Guided setup, signed registration, signed MQTT and temporary mode enabled. Conventional self-enrolment, migration, operator actions and promotion disabled. All new reports stay private. |
| Firmware | [Three pinned setup images](firmware.json) unchanged. Discovery reported stable 0.3.2. No upgrade passed the review gate, so the flasher holds application updates. |

## Live trial

Chromium used the public HTTPS site with a simulated USB port and radio.
The API, database, owner login, signed WebSocket and private packet path
were real. Each trial used a new ephemeral key. The evidence omits account
details, cookies, credentials, keys and traffic payloads.

### First registration and offline expiry

| UTC | Observation |
| --- | --- |
| 00:44:27.398 | USB proof created the observer with a deadline of 01:44:27.398, exactly 3,600 seconds later. |
| 00:44:28 | One password issued. Reporting activated and the signed MQTT login succeeded. The password was absent from serial commands. |
| 00:44:32 | The status and first private RX were recorded separately. The device had no public node or packet. |
| 00:44:44 | The owner signed in and saw the same deadline. Browser storage and cookies held no plaintext password. |
| 01:04:47 | The client had received 50 MQTT heartbeat replies. The one-hour deadline remained unchanged. |
| 01:06 | The test client process terminated early. The observer remained offline, with its original deadline and private receipt. |
| 01:10 | The DEV API update restarted only the backend. Two requests returned 502 during startup. Public sign-up and internal database, legacy MQTT and connector readiness were confirmed by 01:10:29. The stored deadline survived the restart. |
| 01:44:12.750 | The disconnected observer remained present 15 seconds before expiry. Its shorter setup transaction had already expired. |
| 01:44:28.827 | On the first post-deadline check, all 11 private, ownership and session counts were zero. The public node and packet counts for the test key were also zero. The worker reported one removal. |

### Connected trial on the final website

| UTC | Observation |
| --- | --- |
| 01:16:19 | The final entry point went live. The HTML matched the installed index on both flasher routes, `/login` and `/install`. All 188 website files and 44 companion files passed checksum verification. |
| 01:16:32.781 | A second USB proof started a fresh one-hour registration. Its deadline was 02:16:32.781. |
| 01:16:35 | The gateway accepted a new signed login over `wss://dev.ukmesh.com/mqtt-device`. |
| 01:16:39 | The second observer had one private receipt, a fresh status, no public packet and no public node. |
| 01:17:02 | The new account signed in. The portal and database deadlines agreed. The alert view was empty. The client continued sending a heartbeat every 24 seconds. |
| 01:44:52 | The first registration expired independently. The second socket was still connected and its receipt and original deadline remained in place. |
| 02:16:32.882 | After 149 heartbeat replies, the client saw the connection terminate 101 ms after the stored deadline. Its WebSocket reported 1006 on termination. |
| 02:16:34.417 | The first post-expiry query found zero rows across all 11 checks. There was no public node or packet. The alert, packet sharing and public feed checks also returned zero. |
| 02:16:34.940 | The former owner session returned HTTP 401. |
| 02:16:35.151 | A fresh signed MQTT login over a new secure connection was denied with WebSocket policy close 1008. |
| 02:17:06 | The worker reported two removals and no expiry errors. The private connector and legacy broker were ready. |

Each trial checked the observer, setup transaction, receipt, witness,
assessment window, incident, observer audit, USB grant, grant audit, account
and session tables for its own test identity. The client measured the
disconnect time. The readbacks give an upper bound on the time to delete each record.

### Proxy logging

The initial DEV log filter covered the enrolment, verification and signed
socket routes. During the two synthetic trials the existing dashboard also
requested packet sharing with a device public key in the query. Both DEV
proxies logged that request once per test. Neither request contained a
password or private key. The early access log entries follow
the host’s normal retention policy. No shared logs were erased.

Both proxies were updated at 01:20 UTC. The additional filter covers packet
sharing, live and last-hop queries. After a graceful reload, five marked
requests to protected API paths produced zero entries on each proxy. An
ordinary page request produced one entry on each. The active socket stayed
connected. The proxy staging script and isolated Nginx test include the
same check.

## Automated checks

- The signed API and gateway rehearsal passed 36 device checks, 17 owner
  checks, four ACL checks and the last-hop test. The full browser journey
  left 113 ordinary main-store tables and the public processor counters
  unchanged before approval. It tried a disabled alert rule before and
  after isolated approval. The same request returned 403 and then 201.
  The live DEV alert table was empty before the change.
- All 24 guided browser checks passed on the deployed build. A separate
  HTTPS check matched the live flasher code, style sheets, deadline component,
  firmware catalogue, licence and all three downloadable images to the
  release hashes. Nothing was written to a physical device.
- The real TLS and broker restart rehearsal passed on loopback using a
  disposable CA. The separate and consolidated restore drills verified the
  credential and signed receipt, ran the expiry worker and preserved the
  established owner. An earlier rehearsal found its default subnet
  already allocated to DEV. The disposable test now selects an unused private subnet.
- Guest Chromium visits to the live site at 390 and 1440 CSS pixels showed
  the model and the one-hour notice with no script error or horizontal
  overflow. The example verification screenshots use a synthetic account
  and simulated dates. Only the two public entry captures use live pages.
- Both backend TypeScript checks, internal contract validation, 24 owner
  route tests and 19 frontend firmware, serial and discovery tests passed.
  The public API contract is unchanged.
- An earlier 4K browser run hit a navigation timeout. The same test passed
  by itself and in the full suite with evidence capture. No time limit or
  assertion was relaxed. The temporary case exercises both open views,
  expiry without a reload and a new journey after an expired cookie.

## Rehearsal and recovery

Use the [operator runbook](runbook.md) for isolated reproduction. See the
[original qualification](qualification.md) for the wider compatibility,
privacy, firmware and rollback evidence. The one-hour policy supersedes
the earlier long-running qualification settings on this host.

For this deployment the private host directory is
`~/.local/state/ukmesh-dev-enrollment`. Its `README.md` records the pinned
service wrapper and restore sequence. These checks are read-only.

```sh
cd ~/.local/state/ukmesh-dev-enrollment
./guided-dev-hour/compose ps
./guided-dev-hour/check
(cd checkpoints/guided-dev-hour && sha256sum --check --quiet SHA256SUMS)
```

Before rollout both DEV databases were dumped in custom format. Each backup
passed a `pg_restore` contents listing and a full read to `/dev/null`. The checkpoint
also covers the prior releases and configuration. Keep it private and
separate from source and evidence. Restore rehearsal used clean disposable
databases. The running databases were never restored from a backup.

For a pause, follow the host runbook to disable registration while retaining
the expiry worker. For a UI rollback, restore the previous entry files from
`ui-releases/7813dcfdcb33/rollback`, index last. The preceding guided version
is `269e25f4c75a`. Its rollback directory contains the pre-guided entry files. Keep the signed restrictions
and expiry worker in place until all temporary grants have drained. The
pre-change service configuration must not be used to process signed devices.

## Open gates

The one-hour DEV service cannot complete a continuous 24-hour assessment.
Real V4, V3 and Wireless Stick Lite V3 tests, on-device TLS rejection,
a reviewed update image and an independent witness trial remain open.
Record them on the [bench worksheet](bench.md). Production remains on hold.
