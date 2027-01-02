# MQTT observer setup and invisible-device troubleshooting

For a new DEV observer, use [the guided flasher](https://dev.ukmesh.com/flash).
[DEV registration](device-observers/README.md) lasts one hour from USB proof.
The portal password is issued once for sign-in and cannot be reset. The device
signs its own login. The conventional broker instructions below apply to
existing password-based devices. Keep conventional self-enrolment disabled
on the one-hour DEV service.

An MQTT connection can succeed while the broker rejects every publish. If your
firmware still uses the default Topic root `meshcore`, your observer will not
feed the dashboard: that literal topic contains neither your IATA code nor your
node public key. Changing your password will not fix this topic error.

## Fix the built-in MQTT firmware

1. Open the [UK Mesh flasher](https://flasher.ukmesh.com), connect to your device
   and read its settings. Select the MQTT broker slot for `mqtt.ukmesh.com`.
2. Keep the credentials issued for your account. Set **IATA** to your location
   code, for example `NCL`.
3. Set **Topic root** to exactly `meshcore/{IATA}/{PUBLIC_KEY}/packets`.
   Keep the braces: the firmware expands both tokens from the device settings
   and its current identity. Include `/packets`; a namespace alone is incomplete.
4. Apply the settings, read them back, and check that MQTT reconnects. For broker
   slot 1, the equivalent serial commands are:

   ```text
   set mqtt.1.iata NCL
   set mqtt.1.topic.root meshcore/{IATA}/{PUBLIC_KEY}/packets
   get mqtt.1.iata
   get mqtt.1.topic.root
   ```

   Replace `NCL` with your location code. If UK Mesh is in another broker slot,
   replace `1` in all four commands with that slot number.
5. Check the [owner dashboard](https://ukmesh.com/login) with your MQTT username
   and password. Once the node is linked and sends a valid status or packet,
   it can appear there. Public dashboards also depend on their network and
   visibility filters.

For example, a device configured with IATA `NCL` publishes packets on
`meshcore/NCL/<its-full-64-character-public-key>/packets` and status on the
equivalent `/status` topic. The broker permits the supported suffixes only for
public keys explicitly granted to your account. Do not put angle-bracket
examples or a shortened key into the actual topic.

The firmware's
[topic builders and token expansion](https://github.com/gadgethd/MeshCore-MQTT/blob/df46fb8d39e2970faf60269cd42ed8e88ad15874/examples/simple_repeater/MqttReporter.cpp)
use a bare `meshcore` literally, replace `/packets` with `/status` for status,
and substitute `{IATA}` and `{PUBLIC_KEY}` at runtime. This is why both tokens
and the packet suffix belong in the stored firmware template.

## Read the denial message

After you submit valid MQTT credentials, the owner dashboard can show a recent
broker denial of `meshcore` (or its direct `packets`, `status`, `neighbors` or
`neighbours` child). An unlinked owner sees the repair instructions on the login
form; an existing owner sees a **Recent MQTT publish denial** notice above their
nodes, with the observation time. The login error includes a link to the same
setup instructions on the public Install page.

This is a recent observation, not a live connectivity test. The notice expires
15 minutes after the last observed denial. It depends on the backend seeing
both an authenticated connection and the denial for that exact client ID while
its connection correlation is retained (up to 15 minutes, bounded by the client
cap). Reconnect the device if no hint appears. A missing hint does not prove
that publishing works. Historical denials older than 15 minutes do not create
new notices, and hints are kept only in backend memory.

The firmware may still report MQTT connected: it uses QoS 0, where there is no
per-publish acknowledgement to carry a detailed denial reason back to the
device. The portal explains the broker log evidence after authenticating you.

## Correct topic, but still denied or not linked

Send **sudogadget** on Discord your MQTT username, IATA code and the **full
64-character public key** shown by your device. Never send a password or private
key. Ask for the exact key to be linked to your account and its publish grant
verified. A factory reset or identity change can require a new grant even though
the firmware topic template now expands correctly.

When self-service enrollment is disabled, new grants go through an operator. Broker log
topics and client IDs are claims, not ownership proofs. The operator can use the
existing `newuser --link <username> <full-public-key>` flow for an existing owner,
or finish first-device provisioning for a credential-only account. Those are
operator provisioning actions; users should request the check, not edit ACLs.
After the grant is confirmed, reconnect, send a valid status/packet, and sign in
again. See the [linking design note](designs/generic-owner-linking.md) for the
remaining automation gap.

For a Linux `mctomqtt` bridge, use the bridge's IATA/public-key topic generation
described on the [Install page](https://ukmesh.com/install#mqtt-observer).
The `set mqtt.1.*` commands above configure the built-in firmware, not the Linux
bridge. `/raw` is not a supported MQTT topic; packet bytes belong in the `raw`
JSON field of the `/packets` envelope.

## Flash and enroll MCRS on DEV

Open [the DEV MCRS flasher](https://dev.ukmesh.com/flash) in desktop Chrome or
Edge. The firmware selection covers the 868 MHz Heltec WiFi LoRa 32 V3 and V4
and Wireless Stick Lite V3. Back up an existing identity and settings before
flashing. After the image is written, connect the repeater console and set the
Wi-Fi network, repeater name, admin password and region. The wizard applies the
EU/UK Narrow radio profile. Keep the antenna attached.

Check Wi-Fi after the reboot. Once the repeater has an IP address, choose a
username or link it to your signed-in owner account. The repeater signs the
challenge over USB. Save the generated password when it appears, then use
**Apply MQTT settings over USB**. This writes slot 1 for the DEV broker.
Send a packet from a nearby radio and wait for the page to confirm receipt.
MCRS permits guest telemetry without a guest password.

[Manual enrollment](https://dev.ukmesh.com/flash?mode=manual) also supports
already configured repeaters and Linux bridges.

### Link a repeater to an existing owner account

Sign in on the same UK Mesh site as the flasher. The flasher uses that site's
owner session and links the repeater to the account after USB proof. When
applying MQTT settings, enter the MQTT password you already use for that
account.

For a repeater that already runs compatible firmware, choose **Link a
repeater** in the owner dashboard. Connect it over USB and sign the challenge.
This reads the device's public key and verifies its signature without writing
settings or firmware. The linked device appears in the dashboard while it
waits for its first report. This path supports the USB enrollment command in
MCRS and [MeshCore-MQTT PR 38](https://github.com/gadgethd/MeshCore-MQTT/pull/38).

### Package the DEV firmware

The DEV image combines MCRS [PR 30](https://github.com/neilalexander/mcrs/pull/30)
and [PR 31](https://github.com/neilalexander/mcrs/pull/31). Merge their pinned
heads in a clean, isolated MCRS checkout on the TLS head. The release script
checks both parents and the merged source tree before building with the ESP
Rust toolchain and espflash 4.4.0.

Build the DEV website with `VITE_BUILD_TARGET=dev-website`, `VITE_SITE=dev`
and `VITE_DEV_MQTT_URL=wss://dev.ukmesh.com/mqtt`. Run
`python3 scripts/package-dev-mcrs-firmware.py /path/to/mcrs frontend/dist`
and publish the resulting `dist/mcrs-firmware/` with the website. Publish the
revision directory before the catalog. The catalog supplies the board-specific
image digests and the exact revision the USB setup expects to find on the board.

## Self-service enrollment

When enabled on the Install page, choose a handle and enter the observer's full public key. Choosing `hilltop` creates the MQTT login `hilltop`. Signup checks existing broker credentials, owner accounts and reserved names before issuing the challenge. An unavailable name displays **Invalid username.** Signed-in owners keep their existing username when linking another observer. On
firmware containing MeshCore-MQTT PR 38, connect over USB at 115200 baud and
choose **Sign with USB device**, or paste the displayed `mqtt enroll` command
in a local serial console. Verify the signature within ten minutes. Linux
bridges that already maintain a local hex identity file can sign the same
challenge with their mctomqtt Python environment:

```sh
python3 scripts/sign-mqtt-enrollment.py DIGEST PUBLIC_KEY /path/to/local-identity-file
```

Use **Show MQTT settings** when the broker has applied the grant. Save the
generated 24-character password before leaving the page. Operator-created accounts also get a generated 24-character password. Both paths apply credentials and ACLs by reloading the running broker with SIGHUP. Routine signup requires no service restart. The portal checks for the first packet after
setup. Sign into the owner dashboard before adding an observer to an existing
account. An expired, lost or interrupted credential delivery goes through the
existing operator recovery form. Private keys stay local.

### Deployment

1. Apply migration 165 on a consolidated database. For a separate owner database,
   run `backend/src/db/owner-auth.sql` and then `scripts/lib/restore-owner-grants.sql`
   against that database with the provisioning role. Build the
   backend, frontend and broker reloader from the same revision.
2. Build the Mosquitto 2.1.2 enrollment image from `mosquitto/enrollment`. In
   deployments with a customized broker, install the built plugin into the
   existing compatible broker image to preserve its runtime patches. Place
   `global_plugin /usr/lib/ukmesh_session_scope.so` before authentication plugins
   and the password file in the broker config. Keep the broker configuration’s `enrolled-users/` directory with its password file when backing up or restoring. The reloader records plain self-service usernames there so the broker can isolate their client IDs. Existing prefixed logins retain their original spelling, and their handles remain reserved. Check for existing manually assigned usernames matching `obs.[a-z][a-z0-9-]{0,23}` before upgrading. The plugin will scope their client IDs on their next connection. Restart the broker once in the
   qualification environment. The plugin scopes enrolled client IDs by account
   and leaves credential validation to the password file.
3. Mount the same writable broker configuration directory in the reloader and
   the broker, and their shared broker-owned log directory. Set
   `MQTT_SELF_ENROLLMENT=true` on the reloader and backend,
   `MQTT_ENROLLMENT_ORIGIN` to the exact HTTPS website origin, and use applied
   owner ACLs and the existing owner cookie secret (at least 32 characters).
   The helper checks the broker's live session-isolation lock before installing
   a credential. Upgrade the operator's newuser script for shared file locking.
4. Qualify the USB and Linux paths and check zero gaps on the public socket
   through enrollment and reload bursts on the retained 1× and 10× datasets.
   Keep the production flag off until the checks pass. Turning the flag off
   on both services stops enrollment. Keep the session plugin and ACL
   reconciler running for previously issued accounts.
