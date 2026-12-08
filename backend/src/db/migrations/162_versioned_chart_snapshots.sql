-- Keep the serving and candidate releases independently readable during a rolling upgrade.
SET LOCAL lock_timeout = '5s';
CREATE TABLE analytics.stats_chart_snapshot_versions (
  LIKE analytics.stats_chart_snapshots INCLUDING DEFAULTS INCLUDING CONSTRAINTS,
  PRIMARY KEY (scope_key, schema_version)
);
GRANT SELECT, INSERT, UPDATE ON analytics.stats_chart_snapshot_versions TO meshcore_api, meshcore_worker;
