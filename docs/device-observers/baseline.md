# Guided observer DEV baseline

This snapshot predates the [one-hour DEV deployment](live-dev.md).

Captured 25 December 2026 UTC before changing the checkout. Local branch
`ukmesh-dev` at `9e74c56cdffe1370900fab4d94a6070921014c7d` had only the
pre-existing untracked handoff and output directory. There were two unrelated
active DEV projects on this host. No launcher start, upgrade, deployment, live
login, broker connection or store changes were made.

| Component | Observed baseline |
| --- | --- |
| Enrolment DEV proxy | Nginx on loopback 3015 with a bind-mounted Glass website, separate /api and /mqtt upstreams. Shell image label 6a553747810bf2b78d69507543eaae9df32dbac2. Actual index asset index-BRwZNZ0T.js. A mount can diverge from the image revision. |
| Enrolment DEV backend and broker | b0007043e876e8690ed3aeea91e3524ad690e004. Image IDs 8ec0c85ae825 and 6ec7cd66ac08. Legacy Mosquitto 1883 and WS 9001, scope plugin, ACL and password files. |
| Enrolment DEV storage | PostgreSQL 16 Timescale image 22e8a5ae7aef. Separate meshcore and meshcore_owner_auth databases, both configured as meshcore in this DEV stack. Database volume ukmesh-dev-enrollment_database. Redis and broker data, config and log volumes are separate. |
| Managed DEV | Website 3005 image d633ed091bb83786a546911b553f180d7a4b1f6e with a mounted UI release. Backend 3100 d9611ad5497ec5f594fe98c025309102ddf2c0a7. Sample stores and replay are independent of the enrolment project. |
| Local smoke | 200 for /flash, /install, /login, /mcrs-firmware/catalog.json and /api/mqtt-enrollment/options on 3015. Managed /readyz reported ready, database and MQTT connected. CoreScope and Beacon health returned 200. |
| Disposable baseline | 17 owner integration cases including login, session generation, existing-owner proof and revocation passed. 31 legacy packet, durable intake, credential and access tests passed. Disposable PostgreSQL 16432 and Redis 16379 on loopback only. |
| Backup rehearsal | Fresh, empty pre-change standalone owner schema dumped with pg_dump -Fc for core and public. SHA-256 31c006312d04564b83876b38dc1e8b1aecbd67d09ca7861b5cd78ea0d3a1a91e. Restored into a new disposable database omitting the existing public schema entry, checked accounts and sessions. No live backup was accessed. |

The archived reference passed SHA256SUMS. Both upstream PRs were open and
unmerged when rechecked via GitHub. The installed UK Mesh catalogue and all three
image digests match the pinned [manifest](firmware.json). The local MCRS merge
has the two exact parents in TLS then USB order and the automatic merge tree
`23cd2280220c815cc3644520bcd3b1ad8cffc6a9`. The three archived example
images are unrelated to this release. No serial hardware was present.

The original site was photographed at 390, 1440 and 3840 CSS pixels with
external requests blocked and unauthenticated API fixtures. The shared theme
defines Inter, Share Tech Mono, cyan #4cddf3, dark panels and 44px controls.
The mounted Glass overlay has its own page chrome. The shared React route and
Glass overlay both need the same DEV-only workflow.

No full stack rebuild was attempted on this host because only 3 GiB was free
against the 10 GiB managed stack recommendation. Use the isolated component
rehearsal here. Full-stack procedures remain in [DEV migration](../dev-migration-2.0.md)
and [backup and restore](../runbook-backup-restore.md).
