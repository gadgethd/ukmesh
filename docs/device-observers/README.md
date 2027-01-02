# Guided repeater setup for UK Mesh DEV

The guided flasher is live at [dev.ukmesh.com/flash](https://dev.ukmesh.com/flash).
[Register an existing repeater](https://dev.ukmesh.com/flash?mode=register)
to test reporting without reflashing supported firmware.

**DEV removes each new observer one hour after USB proof.** This also applies
to a proof-only link and to a device added to an existing account. Signing
in, repeating a proof or staying connected does not extend the hour. The
portal shows the UTC deadline. Reports stay private. After expiry, register
again over USB to start a new test. Existing password-based observers keep
their original access. See [the live deployment record](live-dev.md).

### Start here

| Task | DEV entry |
| --- | --- |
| Set up a home repeater | `/flash`. Install, check over USB, then choose Wi-Fi, optional location and reporting. |
| Set up a remote repeater | `/flash?mode=remote`. Power saving on, optional location, no Wi-Fi or registration step. |
| Connect an existing repeater | `/flash?mode=register`. Leave firmware and the radio profile alone. Choose UK Mesh to configure signed reporting in slot 1. |
| Check an upgrade | `/flash?mode=update`. The reviewed application catalogue is empty. No stock pairing or automatic flash. |
| Link an identity without changing the device | Sign in, then `/login?view=link-repeater`. Proof only. |
| Request manual registration from an operator | `/flash?mode=manual` |
| See progress | `/login`. Select the repeater. The time bar measures elapsed time in this window. |
| Review a device | Operator controls are disabled on the live one-hour service. They remain available in the isolated rehearsal. |

**A new portal password is issued once and stays fixed.** Have a password
manager ready before choosing **Get my password**. Save both fields, then
acknowledge the saved copy. The portal can temporarily reveal, copy or download
the original on that screen. Neither the owner nor an operator can retrieve,
replace or reset it, even after an interrupted delivery. Losing the only copy
means losing access after the current session ends. Reflashing does not release
the claim. A new test account and all its sessions are deleted when the
last temporary observer on that account expires. Existing owners keep
their original login and other grants.

The portal password never goes into the repeater. USB proof grants account
control of a specific key. A signed broker login authenticates that key for one
live connection. Only a separate trust decision permits new public contributions.
Proof, login, fresh status and a received packet appear separately in the UI.

### Contents

- [DEV baseline, revisions and backup rehearsal](baseline.md)
- [Deployment boundaries, isolated tests, controls and rollback](runbook.md)
- [Permanent registration build, local rehearsal and deployment controls](production.md)
- [Automated results, evidence and outstanding hardware gates](qualification.md)
- [Blank physical board and real-time trial worksheet](bench.md)
- [Exact setup images and source commits](firmware.json)
- [Internal OpenAPI document](../openapi.yaml)
- [Frontend notices](../../frontend/src/features/mcrs/guided/notices.txt) and
  [MQTT parser licence](mqtt-packet-LICENSE.md). The staged firmware directory
  includes the firmware licence. The local test handover includes the build,
  a source patch with its Git tree ID, checksums and a visual comparison gallery.

**Production remains on hold.** Physical qualification, a reviewed upgrade
and a continuous 24-hour trial with independent witnesses remain open.
A one-hour DEV test cannot establish the 24-hour trust decision.
