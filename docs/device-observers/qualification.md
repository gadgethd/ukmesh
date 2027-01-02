# DEV qualification and release decision

**Initial isolated qualification.** The following results describe the
pre-deployment build. [The live DEV record](live-dev.md) covers the later
one-hour deployment, current checks and limitations. Browser and simulated
clock tests use synthetic accounts, keys and observations. No radio was
attached during these exercises.

## Evidence inventory

The base revision and original service markers are in [baseline.md](baseline.md).
The handover's revision record identifies the resulting Git tree, patch and
checksums. Its gallery links paired full-page and viewport captures. Test
summaries are collected without traffic payloads or real accounts.

The guided suite passed 19 firmware, USB and discovery tests and 23 browser
tests. The owner and device rehearsal passed 17 existing owner checks, four
ACL checks, one last-hop check, 33 device tests, one complete browser journey
and one proxy lifecycle test. Both owner layouts restored. The API contract
retained all 88 original internal paths and schemas and added ten paths.
The public contract stayed byte-for-byte identical. Separate checks confirmed
that the public website, app and unflagged DEV website omit the guided code.

All 60 legacy Glass browser tests passed on the final full run. Earlier
attempts caught a changed firmware integrity message, an interrupted test run
and a five-second topology page reload timeout. The integrity wording was
restored. The existing topology test also passed three isolated repeats on
the same build without assertion or timeout changes.

The existing unit suites passed 271 shared frontend tests, 334 Glass tests,
1,314 backend tests and 22 reloader tests. Of 27 backend skips, 24 subsequently
ran successfully in a 36-test disposable database run. The remaining three
query-plan checks require a live database and were omitted. The operator CLI
and DEV startup checks also passed. These suites overlap. See the handover's
`evidence/RESULTS.md` for the final browser results and retry history.

| Area | Automated evidence | Boundary |
| --- | --- | --- |
| Firmware provenance | GitHub heads for [USB signing](https://github.com/neilalexander/mcrs/pull/30) and [TLS](https://github.com/neilalexander/mcrs/pull/31) matched the two pinned open PRs at inspection. The existing clean merge had the reviewed parents, base and tree. The three staged setup images, partition sectors, application descriptors, versions, board markers, licence and SHA-256 digests passed. | Reused the [pinned catalogue](firmware.json). No moving branch, reference image or stock binary was substituted. |
| MCRS host tests | 133 Rust tests passed on the merge with `cargo test --locked --offline -j2 --package mcrs-repeater --features mqtt`. Cases include signing on privileged USB, authentication formatting, clock, two TLS transports and negative trust checks. | Host logic only. No physical TLS exchange or on-device proof of ordering. |
| Firmware to backend | All three board profiles passed the [interoperability test](../../backend/test/firmwareWire.mjs). A [host fixture](../../scripts/device-dev/observer_fixture.rs) compiled against the pinned Rust source generated an ephemeral USB signature and binary MQTT frames. The backend accepted CONNECT, offline Will, online status, TX and RX for each model. | Local private pipe with a synthetic clock. No private key, login frame or proof saved. This does not qualify a physical device. |
| Browser and USB | Real built site, Web Streams serial fixture, simulated ESP transport and pinned bytes. Home, Remote, offline Home, manual route, register, proof-only link, migration, upgrade hold, unsupported build, port cancellation, different key, interrupted writes, Wi-Fi correction, status vs RX and password loss. | Real Web Serial chooser, bootloader timing, reset lines and flash chip behaviour still need a bench. |
| Updates | Node tests check strict ordering, bad digests, model mismatch, layout, corruption, ambiguous selectors, protected devices, disconnection and activation. In-memory flash checks preserve all bytes outside the selected inactive slot and next selector. Discovery fixtures cover atomic replacement, stale recovery, midnight across DST and source checks. | Official stable metadata returned v0.3.2. No reviewed upgrade digest is eligible. Success fixtures cannot qualify a release. |
| Ownership | Real Ed25519 fixtures and owner transactions check exact origin, CSRF, cookie, expiry, conflicting keys, reserved handles, inventory, ambiguous/concurrent claims and rate limits. Two concurrent credential requests returned one 200 and one 410. Only the first returned a password. Attempts to replace or clear the salted verifier and change login methods failed. The original password still worked. No caller-supplied password, broker fallback, reset route or operator action. Mixed fleets retain the original legacy grant. | Only first delivery can resume, before issuance. A lost issued password is final. |
| Gateway | Real WebSocket and Mosquitto relay, validation, no takeover, colliding abbreviated IDs, single-use logins, forbidden topics, bad Will, retained and malformed traffic, limits, revocation and reconnect. Nginx forwarded the device socket in a temporary Compose project. An admitted session survived 65 seconds of real heartbeats beyond a near-expiry login. An isolated broker restart disconnected it and forced fresh credentials. | Local Nginx TLS termination and a Node test client. No traffic to the live broker. A physical MCRS handshake remains open. |
| Legacy and migration | Existing session, ACL SQL, last-hop, new-user and reloader tests. A valid signature for the established owner starts private testing. The barrier, failed confirmation, new verified ACL, first fresh signed receipt and rollback to identical old ACL bytes were exercised. | The operator still has to verify a real queue drain. No live grant or credential was touched. |
| Restore | Prepared separate and consolidated PostgreSQL 16 layouts and exercised the owner role. Each was dumped in custom format, restored to a fresh database, migrated again and checked for the original verifier, method, state, private receipt, audit, privilege boundaries and enforced immutability. | Empty baseline and synthetic post-change restore exercises only. No live backup, secrets or sessions were copied. |

In the encrypted WebSocket test the Node client verified the server name,
certificate time and trust against a temporary, test-only CA. Wrong hostname,
expiry and untrusted issuer each produced the expected TLS error before any
MQTT CONNECT frame was sent. The admission table was still empty. A valid
connection then used the compiled gateway. The proxy, CA and broker existed
only for the disposable project. This complements the Rust host tests and
does not establish what crosses a physical board's USB or Wi-Fi interface.

The UI rollback test built the prior Glass site from the recorded Git commit,
with example data and the local frontend dependencies. In one intercepted
browser session it rejected a mismatched catalogue before downloading an
image, restored the three verified images and licence before switching the
manifest, and completed a simulated V4 write with a new selection. It switched
back to the prior three-board setup without contacting signed registration,
then returned to the guided interface with the same catalogue. The rebuilt
site is a rollback fixture. A live rollback would need the actual mounted
release and a cache check.

A fresh checkout of the base plus the patch produced a byte-for-byte match
for the entire staged website, including firmware. All installed frontend
package versions matched the lockfile. The original backend installation
differed in five packages, so the clean checkout installed its locked versions
separately. The repository's full `Dockerfile.backend` built successfully
with the native component and the pinned Node 26 Alpine base. The final
rehearsal uses that image for the gateway and restore checks. Earlier
development checks used a temporary compiled runtime. No image was published
or deployed.

The first post-change restore drill produced these SHA-256 references inside
the short-lived database container. Re-running creates fresh salted verifiers
and new dump checksums. The archives were deliberately discarded with the
fixture.

- Standalone `7249b99c670b1921851c4ffe5a01dc9708672fa8132daf07a5c593c49bd506b9`
- Consolidated `433a1dc6fb1d47aa6e2f0bef3a329ebb7e204ff88302430294c2273d787b5c89`

## Privacy and legacy coexistence

The [cross-package journey](../../backend/test/guidedJourney.mjs) served the
built website at an intercepted HTTPS origin, used a fresh signing identity
behind simulated USB and exercised actual owner HTTP routes, PostgreSQL,
Redis, session reload, device admission, private Mosquitto and connector,
operator sign-in and the ordinary packet processor. A second fresh database
was bootstrapped with the normal migrations for the public side.

1. Login, a live status publication, TX and then RX appeared as distinct
   milestones. Only RX started probation. The owner could sign in with a
   single fixed delivery, refresh and see the pending key. An owner without
   public access received neither sharing destinations nor feed permission.
2. While private, one canonical receipt existed in the owner store. Counts
   and row fingerprints were unchanged across all 112 ordinary application
   tables in the disposable main database. There was no packet, node, node
   upsert, forwarding outbox, follow-up, health signal, legacy witness or
   normal processor entry from private traffic.
3. A reasoned **manual** operator approval changed none of those tables
   retroactively. Only the new, distinct post-approval RX reached normal
   processing. Exactly its frame was in the packet table. The original
   receipt stayed private and no immature witness was recorded.
4. After the signed connector stopped, a fresh conventional packet still
   passed through the same processor and persisted. Existing owner tests
   separately exercised conventional login and session generation.

**No private observation reached the tested public paths.** The routing
boundary is upstream of maps, charts, API responses, realtime events, caches,
coverage, paths, alerts, sharing, exports and companion applications. Those
consumers were checked at their shared entry and persistence boundaries.
This was not a full independent run of every downstream service, an actual
broker ACL reload or a measurement of production behaviour.

## Qualification policy and synthetic calibration

The deterministic clock starts at midnight UTC on 1 October 2026. Inputs are
synthetic and do not come from production. The thresholds use a union of
canonical IDs across the rolling interval. The policy has no weighted score.

| Fixture | Observed decision |
| --- | --- |
| Exactly 100 RX, 30 matches, two owners, six elapsed hours | Eligible at the first complete 24-hour boundary plus allowance. Two racing workers wrote one decision. Approval time was the worker decision time. |
| One less than each minimum independently, a serious incident, a missing watermark or disabled promotion | No automatic approval. An incomplete interval cannot count as a pass. |
| Different hops, repeated IDs, exact ±30 seconds, outside the interval, same owner, ambiguous grant, immature, revoked and quarantined witnesses | Counts used the route-independent ID and eligible independent owners. A sender's fallback hash could not supply an ID. |
| 37 IDs / 29 matches over four hours, then 51 / 42 over five more, then 12 unique unmatched IDs | Extended twice. The rolling distinct set reached 100 on day three and passed. Unmatched IDs contribute to volume. |
| 151 IDs with eight matches, or 12 IDs with none | Private after seven days. Review with continuing daily checks. Evidence rolled out of the seven-day window. Summaries survived cleanup. |
| Repeated historical or tightly correlated streams, ambiguous attribution, implausible changes, store pressure | Serious unresolved flags blocked automatic approval. Ambiguous legacy keys stayed outside the witness index. Storage loss was marked incomplete. Silence caused no penalty. |

A [separate accelerated trial](../../backend/src/device/qualification.integration.test.ts)
exercised real registration, signed admission and the routing gate. It sent
100 distinct decoded RX IDs plus a duplicate via another path, with a constant
untrusted hash. Two synthetic established owners reported 30 of the same
payloads after two hops on the exact ±30-second edges. No receipt, witness
or window row was seeded directly. The decision waited for both watermarks
and the matching allowance. At the boundary, the SQL result was exactly
100 / 30 / 2 / 6 with zero serious flags. Delivery after approval did not
release packets received before or at that decision. New traffic reached
the public callback, and witness eligibility began precisely seven days
after approval. The receipt and assessment clocks were simulated. This
test used one local process and the real owner database fixture.

The prior historical rates in the brief were calibration context only. These
checks cannot establish an acceptance rate, genuine hardware, physical
location, genuine RF reception or resistance to coordinated copying. A signed
device can still report copied traffic. The in-memory anomaly samples are
bounded and reset on process restart. Keep human investigation available.

## Open bench and real-time gates

No `/dev/ttyUSB*` or `/dev/ttyACM*` serial device was present on the host.
There are no physical passes. Use the [blank bench record](bench.md) in the order below. A successful unit test
or USB simulation cannot close a board row.

| Order and device | Reviewed setup bytes | Physical flash, display and settings | USB proof and one-time delivery | TLS, signed session and real RF | Protected upgrade |
| --- | --- | --- | --- | --- | --- |
| 1. Heltec WiFi LoRa 32 V4, 16 MB | Verified | Blocked, no board | Blocked | Blocked | Blocked, no qualified newer app |
| 2. Heltec WiFi LoRa 32 V3, 8 MB | Verified | Blocked, after V4 | Blocked | Blocked | Blocked, no qualified newer app |
| 3. Heltec Wireless Stick Lite V3, 8 MB | Verified | Blocked, after V3, no OLED | Blocked | Blocked | Blocked, no qualified newer app |

For each board, record the printed model, anonymised bench reference,
firmware revision and image hash, browser/OS, antenna and cable, UTC times,
operator and outcome. Keep actual identity comparison private. Capture no
credentials, raw serial transcript, exact home coordinates, real key or
operator session in the report.

1. Confirm the guide's antenna, USB direction, PRG or USER and RST cues
   against the hardware. Check protected-device refusal, known mismatched
   8 MB image refusal, deliberate backup, verified installation, actual
   reset timing, fresh serial selection and correct display.
2. Compare the profile and key after reconnect, including region, coordinates,
   Wi-Fi/IP, time sync, owner note and unused slots. Test loss at each write
   boundary on a sacrificial device. Confirm read-only retry before making
   any more changes.
3. Verify USB proof, single delivery and sign-in. With approved isolated test
   infrastructure, check wrong host, untrusted chain, expired certificate,
   failed handshake and unavailable clock. Require evidence that no MQTT
   credentials arrive on any failing connection. Do not install a bypass.
4. Check a valid TLS connection, online status, independent TX and real RX,
   disconnection, fresh reconnect, broker restart, revocation and private
   isolation. After a reviewed newer application exists, compare identity,
   configuration and every protected partition before and after successful
   and interrupted upgrades, with no trust change.
5. For the 24-hour trial, use one new candidate and at least two independently
   owned, already eligible DEV witnesses on the test network. Begin at the
   first real eligible RX. Keep both reference sources and clocks healthy
   without interruption for 24 elapsed hours plus the matching allowance and
   next worker run. Record redacted milestones, totals, watermark continuity,
   flags, outcome, private sink checks and the first fresh public receipt
   only if approved. Do not insert synthetic packets into this trial. If
   continuity breaks, mark the run incomplete and schedule a new genuine
   window.

**Real-time evidence** — No eligible physical candidate or independent DEV
witnesses were available. No such trial was started. The simulated overnight
checks and short real-time lease exercise are different tests.

## Production readiness

**Hold.** This release is for isolated development. Require completed board
and witness evidence, a verified upgrade path, an authorised TLS/proxy and
legacy drain rehearsal, independent review of permissions, privacy and abuse
handling, representative storage and capacity measurements, operator support
for permanent credential loss, and a tested recovery plan with current backup
references. Multi-instance coordination, production infrastructure and
rollout are outside this candidate. No external integration was changed.
