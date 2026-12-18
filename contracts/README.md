# Shared definitions

These files own definitions consumed by more than one runtime. They do not
replace the backend HTTP contracts or OpenAPI schema.

- `public-data.json` contains public channel labels/slugs and stats section
  membership. Crypto keys and confidential runtime channels stay in the backend.
- `link-v3.json` owns shared Redis keys, admission key order and limit metadata.
  `link-v3-admit.lua` owns admission transitions and the positional argument and
  return protocol. Producers retain argument packing, payload serialization,
  identity generation, configuration parsing and heartbeat policy.
- `initial-state-columns.ts` owns the optional `columns-v1` bootstrap transport.
  Its encoder accepts trusted PostgreSQL DTO records with ordinary data properties,
  native Dates and parsed JSON, without accessors or custom JSON hooks. The final
  wire stringify preserves JSON value semantics. Its decoder validates parsed wire
  input and restores the existing row envelopes before application handlers run.
  Database scope, privacy, freshness, admission and byte limits remain server-owned.
- `uk-boundary.ts` classifies original site coordinates against the GBR geometry
  from the pinned `rf-coverage/boundaries/uk-operational-v1.geojson` file.
  Home and the Statistics service share all its vertices, including Northern
  Ireland and the Scottish islands. The server also excludes Crown dependencies
  from neighbouring countries. The simplified SVG is used only for drawing.

Run `node scripts/generate-shared-contracts.mjs` after editing these sources.
Commit the generated package-local adapters with the source change. CI checks
their exact contents with `--check`; ordinary package/container builds need no
repository-root lookup, additional build context or generator at runtime.

## International areas

Statistics also checks the European polygons of its twelve monitored countries
on the backend. It uses the same Natural Earth Admin 0 1:10m release as the UK
boundary and keeps holes for enclaves. A site must lie on eligible land or
within 250 m of its generalised shoreline. Exact UK and Crown dependency
membership takes precedence. The allowance skips land borders with neighbours,
including neighbours outside the reporting list. The country name is an
estimate, especially close to a boundary.

To regenerate, download [Natural Earth Admin 0 Countries 5.1.1](https://naturalearth.s3.amazonaws.com/10m_cultural/ne_10m_admin_0_countries.zip)
and run `node scripts/generate-statistics-areas.mjs /path/to/ne_10m_admin_0_countries.zip`.
The script verifies the pinned SHA-256 before extraction. Append `--check` to
compare the checked-in data without writing. Builds use the committed shapes
and have no network dependency.
