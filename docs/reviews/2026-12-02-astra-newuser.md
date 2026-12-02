# UKMesh credential-only owner promotion (#785)

At base `63dd5645e`, the fake-Docker invocation of `--create-owner` exited 1 with `unknown option: --create-owner`. The script selected `meshcore_owner_auth` for every owner query and required both a map entry and an account for `--link`. Migration 073 and the SQL in `backend/src/db/ownerAuth.ts` place the account and grant tables in `core`.

The script now uses the backend's Compose-resolved `OWNER_DATABASE_URL`, including the host, port, login and libpq options. A shell override takes precedence over the stack's `.env`. The default database is `meshcore`. If a legacy Compose fallback selects a different database, the script requests an explicit URL before issuing SQL. Owner queries select `core` explicitly, including when the URL puts another schema first. The separate dashboard lookup still queries the primary analytics database.

`--create-owner` requires the existing broker credential, an unmapped username, an absent owner account and explicit confirmation for every key. A plain account insert also rejects a concurrent creator. The backend startup reconciler reads the new map and writes the audited grants and ACL. The script waits for `/healthz`, verifies the database rows and four broker topics per key, runs `scripts/refresh-owner-baseline.sh --apply --recreate`, and requires `/readyz` before reporting success. Waiting for readiness before refreshing the baseline would deadlock on expected inventory drift.

Input and preflight failures exit before provisioning writes. Failures during reconciliation or activation require compensation across PostgreSQL, Compose and the filesystem. The script restores the map and baseline pointer, removes the account it created, and checks restored readiness when it applied backend configuration. Broker observations and grant audit history are preserved. The baseline helper can retain an inactive export and an environment backup. A host failure or unavailable dependency during compensation can require operator recovery.

## Verification

The promotion fixture ran the real baseline helper from a temporary stack with Docker substituted. It checked one account, one map entry, one reconciled grant, all four ACL topics, export, validation, recreation and final readiness. A retry left the event counts unchanged. Other fixtures covered multiple keys, database and map conflicts, a concurrent insert, missing prerequisites, non-default DSNs, and failures during grant readback, baseline validation, recreation and final health. Production PostgreSQL, Mosquitto and Compose were outside this run. ShellCheck was unavailable.

## Operator commands

After the reviewed script is installed in the stack and the two node keys have been confirmed, run each promotion on the stack host. Each command preserves the existing MQTT password and recreates the backend to apply the map and validated baseline.

```bash
cd /home/ben/ukmesh/meshcore-analytics
read -r -p 'Confirmed gallie node public key: ' GALLIE_NODE_KEY
./scripts/newuser.sh --create-owner --confirm-owner-grant "${GALLIE_NODE_KEY:?}" gallie
read -r -p 'Confirmed floatingboater node public key: ' FLOATINGBOATER_NODE_KEY
./scripts/newuser.sh --create-owner --confirm-owner-grant "${FLOATINGBOATER_NODE_KEY:?}" floatingboater
```

The SHA below identifies the tested implementation. The handoff is the next documentation-only commit.

```text
LANE: newuser
STATUS: DONE
BRANCH: burn/astra-newuser-20261203 @ afc2ff76c80f
TESTS: 4 passed / 0 failed (bash scripts/test-newuser.sh, bash scripts/test-infra-compose.sh, bash -n scripts/newuser.sh, bash -n scripts/test-newuser.sh)
EVIDENCE: scripts/newuser.sh, scripts/test-newuser.sh, backend/src/db/ownerAuth.ts, backend/src/owner/ownerAclReconciler.ts, scripts/refresh-owner-baseline.sh
REMAINING: none in this lane
LIVE-APPLY: From /home/ben/ukmesh/meshcore-analytics with the confirmed keys, run ./scripts/newuser.sh --create-owner --confirm-owner-grant "${GALLIE_NODE_KEY:?}" gallie and then ./scripts/newuser.sh --create-owner --confirm-owner-grant "${FLOATINGBOATER_NODE_KEY:?}" floatingboater.
```
