# UKMesh identity audit CI flake (#735)

At base `63dd5645e`, both fixture paths went straight from `pool.end()` to a forced drop. Neither pool had an idle error listener. The four original tests passed on the existing disposable PostgreSQL 16 container `ukmesh-identity-plain`. The intermittent CI termination did not recur locally, so its original cause remains unconfirmed.

All three database-backed tests now share teardown. After closing the fixture pool, it queries the admin connection for sessions attached to that scratch database. If sessions remain, an ordinary DROP gives disconnecting clients PostgreSQL's bounded wait. If that fails, teardown records the error and attempts forced cleanup once. Both pools report idle errors with their role and scratch database name, and teardown fails on recorded errors. Failed tests and surviving sessions also print the pre-drop activity snapshot.

## Verification

- The targeted file passed all five tests with zero skips. A one-shot Node 22.22.2 runner shared the disposable container's loopback network, mounted the worktree read-only and used the container's local trust authentication.
- A temporary copy of the fixture held a separate client open after executing `SELECT 735 AS survivor_probe`. TAP reported one expected hook failure after 5.36 seconds for `meshcore_identity_readers_12_1796240973248`. The pre-drop snapshot showed PID 15261, state `idle`, backend start `2026-12-02T19:49:33.344Z`, and the probe query. A subsequent exact-name count in `pg_database` returned 0.
- With `TEST_INGEST_DATABASE_URL` unset, the new idle-error unit test passed independently. It checks that the logged error identifies the scratch database and retains the original cause.
- In `backend/`, `npx tsc --noEmit` passed. A separate TypeScript check explicitly included the audit test because the backend configuration excludes test files.

The SHA below identifies the tested code commit. The following commit adds this handoff.

```
LANE: ukmesh-ci-flake
STATUS: DONE
BRANCH: burn/astra-ukmesh-ci-flake-20261203 @ 1798605df
TESTS: 5 passed / 0 failed / 0 skipped (cd backend && node --import tsx --test --test-reporter=tap src/db/identity-decryptions.audit.test.ts)
EVIDENCE: backend/src/db/identity-decryptions.audit.test.ts; controlled survivor snapshot and cleanup check above; npx tsc --noEmit passed
REMAINING: none
LIVE-APPLY: none
```
