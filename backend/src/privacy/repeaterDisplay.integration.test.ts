import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';

const fixture = process.env['TEST_SPAM_PGLITE_MODULE'];

test('private repeater display is fixed and relay collisions do not suppress traffic', {
  skip: fixture ? false : 'PostgreSQL-WASM fixture unavailable',
}, async t => {
  const { PGlite } = await import(fixture!);
  const db = await PGlite.create();
  t.after(() => db.close());
  await db.exec(`
    CREATE ROLE meshcore_api;
    CREATE ROLE meshcore_worker;
    CREATE SCHEMA core;
    CREATE TABLE core.nodes (node_id text primary key, role int, network text, name text,
      lat float8,lon float8,last_seen timestamptz,is_online boolean,last_status_at timestamptz,
      last_mqtt_observer_seen_at timestamptz,last_path_evidence_at timestamptz,iata text,elevation_m int);
    CREATE TABLE core.node_map_suppressions(node_id text);
    CREATE TABLE core.private_node_prefixes(node_id text,network text);
    INSERT INTO core.nodes(node_id, role, network, name, lat, lon)
      VALUES (repeat('AB',32),2,'ukmesh','Hidden 🚫',52,-1),
             (repeat('CD',32),1,'ukmesh','Client 🚫',52,-1);
    INSERT INTO core.private_node_prefixes SELECT node_id,network FROM core.nodes;
    CREATE TABLE packets (network text,rx_node_id text,src_node_id text,path_hashes text[],
      path_hash_size_bytes int,packet_type int,payload jsonb,is_private boolean,visibility_ok boolean);
    CREATE FUNCTION meshcore_path_is_valid(text[],int) RETURNS boolean LANGUAGE sql AS
      'SELECT $2 BETWEEN 1 AND 3 AND length($1[1])=$2*2';
  `);
  await db.exec(await readFile(new URL('../db/migrations/170_private_repeater_display.sql', import.meta.url), 'utf8'));
  const masks = async () => (await db.query('SELECT * FROM core.public_repeater_masks')).rows;
  const [point] = await masks();
  assert.equal((await masks()).length, 1);
  assert.equal(point.name, 'Private');
  assert.equal(point.public_key, null);
  assert.equal(point.node_id.slice(0,6), 'ABABAB');
  assert.notEqual(point.node_id, 'AB'.repeat(32));
  const distance = 111195 * Math.hypot(point.lat - 52, (point.lon + 1) * Math.cos(52 * Math.PI / 180));
  assert.ok(distance >= 805 && distance <= 1609.344);
  await db.exec(`UPDATE core.nodes SET name='Changed 🚫',lat=52.00001 WHERE role=2;`);
  assert.deepEqual(await masks(), [point]);
  await db.exec(`
    CREATE TRIGGER classify BEFORE INSERT ON packets FOR EACH ROW EXECUTE FUNCTION classify_packet_privacy();
    INSERT INTO packets(network,src_node_id,path_hashes,path_hash_size_bytes,packet_type,payload)
      VALUES ('ukmesh',NULL,ARRAY['AB'],1,5,'{}'),
             ('ukmesh',NULL,ARRAY['ABAB'],2,5,'{}'),
             ('ukmesh',NULL,ARRAY['ABABAB'],3,5,'{}'),
             ('ukmesh',NULL,ARRAY['ABAB'],3,5,'{}'),
             ('teesside',repeat('AB',32),ARRAY['FF'],1,4,'{}'),
             ('ukmesh',NULL,ARRAY['FF'],1,4,'{"appData":{"name":"First 🚫"}}');
    INSERT INTO core.nodes(node_id,role,name,last_mqtt_observer_seen_at)
      VALUES(repeat('EF',32),2,'Receiver 🚫',now());
  `);
  assert.equal((await db.query("SELECT name FROM core.nodes WHERE node_id=repeat('EF',32)")).rows[0].name, 'Receiver');
  assert.equal((await db.query('SELECT count(*)::int n FROM packets WHERE visibility_ok')).rows[0].n, 3);
  assert.equal((await db.query('SELECT count(*)::int n FROM packets WHERE is_private')).rows[0].n, 2);
  assert.equal((await db.query("SELECT count(*)::int n FROM core.public_path_nodes WHERE name LIKE '%🚫%'")).rows[0].n, 0);
});
