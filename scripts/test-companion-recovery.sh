#!/usr/bin/env bash
set -euo pipefail
umask 077
script_dir=$(cd "$(dirname "$0")" && pwd)
source "$script_dir/lib/analytics-snapshot.sh"
source "$script_dir/lib/companion-recovery.sh"
work=$(mktemp -d)
pg=''
cleanup() { if [[ -n "$pg" ]]; then docker rm -fv "$pg" >/dev/null; fi; rm -rf "$work"; }
trap cleanup EXIT
mkdir -m 700 "$work/source" "$work/payload" "$work/restore"
python3 - "$work/source" <<'PY'
import json,sqlite3,sys
from pathlib import Path
d=Path(sys.argv[1]); db=sqlite3.connect(d/'analyzer.db')
db.executescript('PRAGMA journal_mode=WAL; CREATE TABLE transmissions(id PRIMARY KEY); INSERT INTO transmissions VALUES (1); CREATE TABLE public_projection_state(singleton INTEGER PRIMARY KEY); INSERT INTO public_projection_state VALUES (1);')
db.close()
(d/'config.json').write_text(json.dumps({'publicProjection':True,'dbPath':'/data/analyzer.db','postgresSources':[{'statePath':'/data/public-pg.json'}]}))
(d/'public-pg.json').write_text('{"lastSeq":1}\n')
PY
python3 "$script_dir/lib/core-projection-backup.py" capture "$work/source" "$work/source/config.json" "$work/payload/corescope-projection.tgz"
pg=$(docker run -d --network none -e POSTGRES_PASSWORD=fixture postgres@sha256:a49f7438ba03589f9b1ca062f2da82e899b48ea1dc50d2449fa09a70be83ebca)
for ((i=0;i<60;i++)); do docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break; sleep 1; done
docker exec -i "$pg" psql -Xq -v ON_ERROR_STOP=1 -U postgres <<'SQL'
CREATE TABLE public.packets(packet_hash bytea PRIMARY KEY);
CREATE TABLE public.channel_messages(id bigint PRIMARY KEY, body text);
CREATE TABLE public.channels(id bigint PRIMARY KEY);
CREATE SCHEMA ukmesh_public;
CREATE TABLE ukmesh_public.state(singleton boolean PRIMARY KEY);
CREATE TABLE ukmesh_public.channels(id bigint PRIMARY KEY);
CREATE TABLE ukmesh_public.messages(id bigint PRIMARY KEY);
CREATE TABLE ukmesh_public.observations(event_id bigint PRIMARY KEY);
INSERT INTO public.channel_messages VALUES (1,'fixture');
INSERT INTO ukmesh_public.messages VALUES(1);
SQL
docker exec "$pg" createdb -U postgres -T postgres fixture_native
docker exec "$pg" createdb -U postgres -T postgres fixture_projection
docker exec "$pg" psql -Xq -U postgres -d fixture_native -c 'DROP SCHEMA ukmesh_public CASCADE' >/dev/null 2>&1
docker exec "$pg" psql -Xq -U postgres -d fixture_projection -c 'DROP TABLE public.packets, public.channel_messages, public.channels'
for layout in combined native projection; do
  database=postgres
  [[ "$layout" == combined ]] || database="fixture_$layout"
  python3 "$script_dir/lib/beacon-baseline.py" "$layout" > "$work/$layout.sql"
  dump_postgres_snapshot "$pg" postgres "$database" "$work/$layout.sql" "$work/payload/beacon-$layout.dump" \
    "$work/payload/beacon-$layout-baseline.json" 'select(type == "object" and length > 0)'
done
for layouts in '["combined"]' '["native","projection"]'; do
  printf '%s\n' "$layouts" > "$work/payload/companion-layout.json"
  stage=$(mktemp -d "$work/restore/run.XXXXXX")
  restore_companions "$pg" postgres "$work/payload" "$stage"
  cmp "$work/source/public-pg.json" "$stage/core-restored/public-pg.json"
done
docker exec "$pg" psql -Xq -v ON_ERROR_STOP=1 -U postgres -d restore_beacon_native -c "UPDATE public.channel_messages SET body='changed'"
if read_analytics_baseline "$pg" postgres restore_beacon_native "$work/native.sql" \
  | jq -e --slurpfile expected "$work/payload/beacon-native-baseline.json" '. == $expected[0]' >/dev/null; then exit 1; fi
echo 'Combined and separate Beacon restores, CoreScope cursor and SQLite restore, and changed-row detection passed'
