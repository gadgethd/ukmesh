# UKMesh #782 beacon rate-limit review

**NEEDS WORK before merge.** Both origins enforce the configured burst and have bounded limiter memory. Direct clients cannot select the bucket through forwarding headers. The branch does not establish the same guarantee across the trusted proxy path.

Reviewed `burn/astra-ukmesh-782-20261203` at `3f85ca88dbc47426a36027383e8d9e413e506c75` against `63dd5645e`. The diff adds a zone and two location directives to each origin, an integration test and a handoff.

## Findings and required fixes

1. **Establish the trusted client identity.** Both Nginx configs at lines 1–12 select the socket peer by default. For four allowlisted peers they accept the text of CF-Connecting-IP if it matches an IP-character pattern. X-Forwarded-For is absent from the key. The pattern neither parses nor canonicalizes an address. Compose identifies two peers as Anubis and configures them to consume that header (`docker-compose.yml:738–780`). Their listeners share the default network with other services. The other two addresses appear only in the origin allowlists in this revision. The config therefore relies on an upstream guarantee that only authenticated ingress can supply that identity and that it supplies one canonical value. A public bypass was not demonstrated. Document the provenance and reachability of each trusted peer, remove unused trust entries, and enforce ingress isolation or authenticated header replacement at the trust boundary. Use a parsed canonical address as the limiter key, with a defined socket-peer fallback for invalid or absent identity.
2. **Cover the trusted path.** The test helper uses loopback sources, both outside the allowlist. Add isolated coverage of a trusted hop with two legitimate client identities, a repeated identity hitting 429, and deterministic handling of missing, malformed and equivalent address representations. Verify at the ingress boundary that a caller-supplied identity is replaced or rejected before it reaches the origin. Keep the existing direct-client and collector-arrival assertions.

## State and test evidence

Each exact beacon location uses the 1 MiB shared-memory zone at 1 request/s with ten excess requests admitted immediately. The zone bounds aggregate limiter state across workers in one Nginx instance. The two origins maintain independent quotas. The tracker script has a separate exact location.

Ran `python3 scripts/test_stats_beacon_limit.py` against an archive of the reviewed revision with a privately extracted Ubuntu Nginx 1.24.0 binary on PATH. **2 passed, 0 failed** in 2.261 seconds. On each origin eleven immediate requests received 204, the next received 429 with forwarding headers present, a second socket source received 204, the tracker remained available, and a request after refill received 204. The stub counted exactly thirteen collector POSTs per origin. Verification covered isolated listeners and the checked-in configuration. Production ingress was outside the review scope.
