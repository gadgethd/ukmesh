# HermesMind #753 — migration 134 cutover runbook

Checked base `63dd5645e`. The existing inventory and repair instructions
omitted the pre-fence sequence and the measured T8 write pause. The new
section records the timings supplied in the lane brief. It puts the repair
after migration 134 and before the planned writer stop, with a 3–4 hour
alternative window and a separate public-read gate.

## Verification

Checked the npm script in `backend/package.json` and parsed both documented
argument lists with `parseConvergenceArgs` from
`backend/src/tools/convergePacketVisibility.ts`, using the real
`validateGeneration` from `backend/src/privacy/convergence.ts`. The offline
Node check evaluated only those function bodies and substituted 123 for
the reviewed generation. Both commands parsed at the inclusive 3600000 ms
maximum. The CLI and the new command templates agree.

The brief describes a 30-minute default cap. At this HEAD the implementation
defaults to 30 seconds for inventory and 15 minutes for apply. The runbook
records the 30-minute operational limit separately from those defaults.
The generation reconciler in `backend/src/privacy/generationHealth.ts` derives
applied generation from desired generation, materialized generation and queue
activity. The queue has no independent global generation certificate.

```
LANE: cutover-runbook
STATUS: DONE
BRANCH: burn/astra-cutover-runbook-20261203 @ de0ab4ee8 (runbook commit)
TESTS: 3 passed / 0 failed (node --disable-warning=ExperimentalWarning --input-type=module, offline npm-script and parser checks)
EVIDENCE: docs/privacy-convergence.md, “Cutover: migration 134 pre-fence step”; parser and implementation paths above; git diff --check
REMAINING: none
LIVE-APPLY: documentation only — operator must review with Ben before the next cutover
```
