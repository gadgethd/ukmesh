import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import pg from 'pg';
import { createDisposableDatabase } from '../db/fixtures/disposableDatabase.js';
import { bootstrapBaseSchemaFixture, POST_MOVE_SEARCH_PATH } from '../db/fixtures/baseSchema.js';
import { networkFilters } from '../platform/query/networkFilters.js';
import { convergePacketVisibility } from '../privacy/convergence.js';
import { readPublicResponseGeneration } from '../privacy/responseGeneration.js';
import { createStatsRepository } from './statsRepository.js';
import { createStatsService } from './statsService.js';
import { persistEntriesCore } from '../db/packetBatch.js';
import { buildPacketBatchInput } from '../db/packetInput.js';
import type { DatabaseQueryFn } from '../db/contracts.js';

const endpoint = process.env['TEST_SAMPLE_DATABASE_URL'];

test('summary preserves presence boundaries, role/privacy rules and international scope', {
  skip: endpoint ? false : 'owned loopback TEST_SAMPLE_DATABASE_URL required', timeout: 120_000,
}, async t => {
  const fixture = await createDisposableDatabase(t, endpoint!, 'stats_summary');
  const pool = new pg.Pool({ connectionString: fixture.url, max: 2, options: POST_MOVE_SEARCH_PATH });
  fixture.addCleanup(() => pool.end());
  await bootstrapBaseSchemaFixture(pool);
  await pool.query(await readFile(new URL('../../../scripts/bootstrap-main-runtime-grants.sql', import.meta.url), 'utf8'));
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    // NOW() is fixed for every age boundary and every summary query below.
    await client.query(`INSERT INTO core.nodes
      (node_id,name,network,role,lat,lon,last_seen,last_path_evidence_at,advert_count)
      SELECT lpad(i::text,64,'0'),name,'ukmesh',role,lat,lon,
             NOW()+age::interval,CASE WHEN evidence THEN NOW()-INTERVAL '1 day' END,adverts
      FROM (VALUES
        (1,'Fresh',NULL::integer,51.0,-1.0,'-1 day',false,1),
        (2,'Stale boundary',2,51.0,-1.0,'-14 days',false,1),
        (3,'Map boundary',2,51.0,-1.0,'-28 days',false,1),
        (4,'Old',2,51.0,-1.0,'-29 days',false,1),
        (5,'Future',2,51.0,-1.0,'1 day',false,1),
        (6,'Path presence',2,51.0,-1.0,'-40 days',true,1),
        (7,'Private 🚫',2,51.0,-1.0,'-1 day',false,1),
        (8,'Client',1,51.0,-1.0,'-1 day',false,1),
        (9,'Companion',3,51.0,-1.0,'-1 day',false,1),
        (10,'Role four',4,51.0,-1.0,'-1 day',false,1),
        (11,'Invalid coordinates',2,95.0,-1.0,'-1 day',false,1),
        (12,'Origin',2,0.0,0.0,'-1 day',false,1),
        (13,'Belgian client',1,50.95,4.35,'-30 minutes',false,20),
        (14,'French role four',4,48.85,2.35,'-2 hours',false,10),
        (15,'International boundary',2,48.85,2.35,'-7 days',false,99)
      ) AS data(i,name,role,lat,lon,age,evidence,adverts)`);
    const repository = createStatsRepository({ query: (sql, params) => client.query(sql, params), networkFilters });
    const scoped = await repository.fetchStatsSummary('ukmesh', undefined);
    assert.equal(scoped.staleCount.rows[0]?.count, '1');
    assert.equal(scoped.mapNodeCount.rows[0]?.count, '6');
    assert.equal(scoped.totalNodeCount.rows[0]?.count, '12');
    const lastSeen = (await client.query("SELECT (NOW()-INTERVAL '30 minutes')::text AS value")).rows[0].value;
    assert.deepEqual(scoped.internationalCount.rows, [{
      count_connected: '1', total_adverts: '30', last_seen_at: lastSeen, last_lat: 50.95, last_lon: 4.35,
    }]);
    const observer = await repository.fetchStatsSummary('ukmesh', '1'.padStart(64, '0'));
    assert.equal(observer.mapNodeCount.rows[0]?.count, '1');
    assert.equal(observer.totalNodeCount.rows[0]?.count, '1');
    const empty = await repository.fetchStatsSummary('othernet', undefined);
    assert.equal(empty.staleCount.rows[0]?.count, '0');
    assert.equal(empty.mapNodeCount.rows[0]?.count, '0');
    assert.equal(empty.totalNodeCount.rows[0]?.count, '0');
    assert.deepEqual(empty.internationalCount.rows, [{
      count_connected: '0', total_adverts: null, last_seen_at: null, last_lat: null, last_lon: null,
    }]);

    const key = (value: string) => value.repeat(64);
    await client.query(`INSERT INTO core.nodes
      (node_id,name,network,role,lat,lon,last_seen,advert_count)
      SELECT id,name,network,role,lat,lon,NOW()+age::interval,adverts
      FROM jsonb_to_recordset($1::jsonb) AS fixture(id text,name text,network text,
        role integer,lat double precision,lon double precision,age text,adverts integer)`,
    [JSON.stringify([
      { id: key('A'), name: 'Canonical client', network: 'ukmesh', role: 1, lat: 51, lon: -1, age: '-3 hours', adverts: 10 },
      { id: key('B'), name: 'French relay alias', network: 'northeast', role: 2, lat: 48.85, lon: 2.35, age: '-20 minutes', adverts: 3 },
      { id: key('D'), name: 'Missing canonical', network: 'ukmesh', role: 2, lat: 51, lon: -1, age: '-1 day', adverts: 1 },
      { id: key('F'), name: 'Normalized relay', network: 'ukmesh', role: 2, lat: 51, lon: -1, age: '-2 days', adverts: 1 },
      { id: ` ${key('f')} `, name: 'Legacy relay', network: 'ukmesh', role: 2, lat: 51, lon: -1, age: '-1 day', adverts: 2 },
      { id: key('9'), name: 'Public member', network: 'ukmesh', role: 2, lat: 51, lon: -1, age: '-1 hour', adverts: 1 },
      { id: key('8'), name: 'Private 🚫 alias', network: 'ukmesh', role: 2, lat: 51, lon: -1, age: '-2 hours', adverts: 100 },
    ])]);
    await client.query(`INSERT INTO core.node_identity_aliases(source_node_id,canonical_node_id,confidence,reason)
      VALUES ($1,$2,'high','summary fixture'),($3,$4,'high','summary fixture'),($5,$6,'high','summary fixture')`,
    [key('B'), key('A'), key('D'), key('E'), key('8'), key('9')]);
    const identities = await repository.fetchStatsSummary('ukmesh', undefined);
    assert.equal(identities.staleCount.rows[0]?.count, '1');
    assert.equal(identities.mapNodeCount.rows[0]?.count, '9');
    assert.equal(identities.totalNodeCount.rows[0]?.count, '15');
    const aliasSeen = (await client.query("SELECT (NOW()-INTERVAL '20 minutes')::text AS value")).rows[0].value;
    assert.deepEqual(identities.internationalCount.rows, [{
      count_connected: '2', total_adverts: '43', last_seen_at: aliasSeen, last_lat: 48.85, last_lon: 2.35,
    }]);

    await client.query(`INSERT INTO core.nodes(node_id,name,network,role,lat,lon,last_seen,advert_count)
      VALUES ($1,'Tied Belgian','ukmesh',2,50.95,4.35,NOW()-INTERVAL '5 minutes',1),
             ($2,'Tied German','ukmesh',2,52.52,13.405,NOW()-INTERVAL '5 minutes',1)`, [key('C'), key('7')]);
    const tied = (await repository.fetchStatsSummary('ukmesh', undefined)).internationalCount.rows[0];
    assert.equal(tied?.count_connected, '4');
    assert.equal(tied?.total_adverts, '45');
    assert.deepEqual([tied?.last_lat, tied?.last_lon], [50.95, 4.35], 'both coordinates belong to the same node on ties');

    await t.test('public geography excludes the full UK and distinguishes 19 adverts, 20 and measured zero', async t => {
      await client.query('SAVEPOINT geography');
      const now = (await client.query('SELECT NOW() AS cutoff')).rows[0].cutoff.toISOString();
      const statsCache = new Map();
      const service = createStatsService({
        statsCache, statsCacheTtlMs: 60_000, chartsCache: new Map(), chartsCacheTtlMs: 60_000,
        chartsInflight: new Map(), repository, getPublicVisibilityGeneration: async () => 1, maskDecodedPathNodes: () => [],
      });
      t.after(service.close);
      await client.query(`INSERT INTO core.nodes(node_id, name, network, role, lat, lon, last_seen, advert_count)
        SELECT lpad(i::text, 64, '0'), name, 'geography', 2, lat, lon, NOW() - age::interval, adverts
        FROM (VALUES
          (31, 'Belfast', 54.6, -5.93, '1 minute', 100),
          (32, 'Dublin', 53.35, -6.26, '2 minutes', 4),
          (33, 'Cork', 51.9, -8.47, '3 minutes', 5),
          (34, 'Western Ireland', 53.27, -9.05, '4 minutes', 5),
          (35, 'French coast', 50.95, 1.85, '5 minutes', 5),
          (36, 'Edinburgh', 55.95, -3.19, '6 minutes', 100),
          (37, 'Orkney', 58.98, -2.96, '7 minutes', 100),
          (38, 'Shetland', 60.8, -.85, '8 minutes', 100),
          (39, 'London', 51.5, -.1, '9 minutes', 100),
          (40, 'Jersey', 49.19, -2.1, '1 minute', 100),
          (41, 'Guernsey', 49.46, -2.54, '1 minute', 100),
          (42, 'Private 🚫', 53.35, -6.26, '1 minute', 100),
          (43, 'Future', 53.35, -6.26, '-1 minute', 100),
          (44, 'South coast UK', 50.72, -1.88, '1 minute', 100)
        ) AS data(i, name, lat, lon, age, adverts)`);
      const read = async () => {
        statsCache.clear();
        const result = await service.getStatsSummary('geography', undefined) as Record<string, unknown>;
        assert.equal(result.internationalAsOf, now);
        assert.ok(!Object.hasOwn(result, 'total_adverts') && !Object.hasOwn(result, 'last_lat'));
        return [result.internationalStatus, result.internationalNodes, result.internationalLastCountry,
          result.internationalLastSeen == null ? null : Date.parse(String(result.internationalLastSeen))];
      };
      assert.deepEqual(await read(), ['below-threshold', 0, null, null]);
      await client.query("UPDATE core.nodes SET advert_count = 5 WHERE network = 'geography' AND name = 'Dublin'");
      assert.deepEqual(await read(), ['reported', 4, 'Ireland', Date.parse(now) - 120_000]);
      await client.query("UPDATE core.nodes SET last_seen = NOW() - INTERVAL '1 hour' WHERE network = 'geography' AND advert_count = 5");
      assert.deepEqual(await read(), ['reported', 0, 'France', Date.parse(now) - 3600_000]);
      await client.query('ROLLBACK TO SAVEPOINT geography');
    });

    // Identity changes above advance policy and can queue rematerialization.
    // Construct the chart fixture under the same ready policy as the worker.
    await client.query('COMMIT');
    const policy = await client.query('SELECT generation::text FROM ops.public_visibility_state WHERE singleton');
    await convergePacketVisibility(pool, { apply: true, expectedGeneration: policy.rows[0].generation });
    await client.query('BEGIN');
    const generation = await readPublicResponseGeneration((sql, params) => client.query(sql, params));

    await t.test('admitted receptions reconcile across receivers, replays, partial UTC hours and the UK clock change', async t => {
      await client.query('SAVEPOINT receptions');
      await client.query("SET LOCAL TIME ZONE 'Europe/London'");
      const end = Date.parse('2026-10-25T02:15:00Z');
      t.mock.timers.enable({ apis: ['Date'], now: end });
      const query: DatabaseQueryFn = (sql, params) => client.query(sql, params);
      const receive = (id: number, at: string, rxNodeId?: string) => ({
        input: { ...buildPacketBatchInput({
          packetHash: 'same-payload', network: 'receptions',
          topic: 'meshcore/LHR/fixture/packets', packetType: 5, hopCount: 0, routeType: 1,
          rawHex: '00', rxNodeId, srcNodeId: key('2'),
        }), time: new Date(at) },
        observationId: '00000000-0000-4000-8000-' + String(id).padStart(12, '0'),
      });
      const a = key('3'), b = key('4');
      const first = receive(100, '2026-10-25T00:59:59Z', a);
      await persistEntriesCore([
        first, first, receive(101, '2026-10-25T00:59:59Z', b),
        receive(102, '2026-10-25T01:00:00Z', a),
        receive(103, '2026-10-25T02:01:00Z'),
        receive(104, '2026-10-24T02:15:00Z', a),
        receive(105, '2026-10-24T02:14:59Z', b),
        receive(106, '2026-10-25T02:15:00Z', b),
        receive(107, '2026-10-25T03:00:00Z', a),
      ], query, true, work => work(query));
      await persistEntriesCore([receive(100, '2026-10-25T01:00:02Z', a)], query, true, work => work(query));
      const charts = await repository.fetchChartsData('receptions', undefined, generation);
      assert.equal(charts.windowEnd, new Date(end).toISOString());
      assert.equal(charts.phResult.rows.length, 25);
      assert.equal(charts.rhResult.rows.length, 25);
      assert.equal(charts.sumResult.rows[0]?.unique_radios_24h, '1');
      const counts = (rows: typeof charts.phResult.rows) =>
        rows.filter(row => Number(row.count)).map(row => [new Date(row.hour).toISOString(), Number(row.count)]);
      assert.deepEqual(counts(charts.phResult.rows), [
        ['2026-10-24T02:00:00.000Z', 1],
        ['2026-10-25T00:00:00.000Z', 2],
        ['2026-10-25T01:00:00.000Z', 1],
        ['2026-10-25T02:00:00.000Z', 1],
      ]);
      const scoped = await repository.fetchChartsData('receptions', a, generation);
      assert.equal(scoped.phResult.rows.reduce((sum, row) => sum + Number(row.count), 0), 3);
      const channelCount = async (observer?: string) => {
        const { rows } = await repository.fetchChannelTraffic('receptions', observer, charts.windowEnd);
        return rows.reduce((sum, row) => sum + Number(row.count), 0);
      };
      assert.equal(await channelCount(), 5);
      assert.equal(await channelCount(a), 3);
      const rollups = createStatsRepository({ query, networkFilters, aggregateReadsEnabled: true });
      const aggregate = await rollups.fetchChartsData('receptions', undefined, generation);
      assert.deepEqual(counts(aggregate.phResult.rows), counts(charts.phResult.rows));
      t.mock.timers.setTime(Date.parse('2026-10-25T03:00:00Z'));
      const aligned = await repository.fetchChartsData('receptions', undefined, generation);
      assert.equal(aligned.phResult.rows.length, 24);
      assert.equal(aligned.rhResult.rows.length, 24);
      assert.equal(aligned.phResult.rows.reduce((sum, row) => sum + Number(row.count), 0), 5);
      assert.deepEqual(counts((await rollups.fetchChartsData('receptions', undefined, generation)).phResult.rows), counts(aligned.phResult.rows));
      await client.query('ROLLBACK TO SAVEPOINT receptions');
    });

    await client.query(`INSERT INTO mesh.packets(time, packet_hash, network, topic, rx_node_id, iata)
      SELECT NOW() - age::interval, packet_hash, 'ukmesh', topic, observer, iata
      FROM (VALUES
        ('26 hours', $1::text, 'meshcore/LHR/a/packets', $3::text, 'lhr'),
        ('1 second', $1, 'meshcore/LHR/b/packets', $4, ' LHR '),
        ('2 minutes', $1, 'meshcore/LHR/a/packets', $3, 'LHR'),
        ('2 days', $2::text, 'meshcore/LHR/f/packets', $5::text, 'LHR'),
        ('3 minutes', $2, 'meshcore/unknown/a/packets', $3, NULL),
        ('1 second', repeat('6', 64), 'meshcore/LHR/invalid/packets', 'invalid', 'LHR'),
        ('1 second', repeat('7', 64), 'meshcore-test/LHR/a/packets', $3, 'LHR')
      ) AS fixture(age, packet_hash, topic, observer, iata)`,
    [key('1'), key('2'), key('A'), key('B'), key('F')]);
    await client.query(`UPDATE mesh.packets SET path_hash_size_bytes = 1, path_hashes = ARRAY['1a','1A','1A']
      WHERE topic = 'meshcore/LHR/b/packets'`);
    await client.query(`INSERT INTO mesh.multibyte_path_facts
      (observation_id, observed_at, packet_hash, network, topic, topic_prefix, path_hashes,
       path_hash_size_bytes, visibility_ok, is_private, visibility_generation, fully_decoded,
       decoded_hops, decoded_path, decoded_node_ids)
      SELECT id::uuid, NOW() - age::interval, packet_hash, 'ukmesh', 'meshcore/LHR/a/packets',
             'meshcore', ARRAY['1A1A', '2B2B'], 2, TRUE, FALSE, $3::bigint, hops IS NOT NULL,
             hops, decoded_path, CASE WHEN hops IS NOT NULL THEN ARRAY[$1::text,$2::text] END
      FROM (VALUES
        ('00000000-0000-4000-8000-000000000001', '5 minutes', 'longest', 4, 'longer path'),
        ('00000000-0000-4000-8000-000000000002', '2 minutes', 'latest-decoded', 2, 'shorter path'),
        ('00000000-0000-4000-8000-000000000003', '1 minute', 'latest-observation', NULL, NULL)
      ) f(id, age, packet_hash, hops, decoded_path)`, [key('A'), key('F'), generation]);
    const chart = await repository.fetchChartsData('ukmesh', undefined, generation);
    const facts = chart.multibyteSummaryResult.rows[0];
    assert.equal(facts?.multibyte_packets_24h, '3');
    assert.equal(facts?.fully_decoded_multibyte_24h, '2');
    assert.equal(facts?.latest_multibyte_hash, 'latest-observation');
    assert.equal(facts?.latest_fully_decoded_hash, 'latest-decoded');
    assert.equal(facts?.latest_fully_decoded_path, 'shorter path');
    assert.equal(facts?.longest_fully_decoded_hash, 'longest');
    assert.equal(facts?.longest_fully_decoded_path, 'longer path');
    assert.deepEqual(chart.pcResult.rows, [{ prefix: '1A', repeats: 3 }]);
    assert.deepEqual(new Map(chart.pathHashWidthsResult.rows.map(row => [row.hash_hex_len, row.hop_count])),
      new Map([['2', '3']]));
    const diversity = chart.observerDiversityResult.rows[0];
    assert.equal(diversity?.total_packets, '3');
    assert.equal(diversity?.single_observer_packets, '3');
    assert.equal(diversity?.max_observers, '1');
    const times = (await client.query(`SELECT (NOW() - INTERVAL '1 second')::text AS lhr,
      (NOW() - INTERVAL '3 minutes')::text AS unknown`)).rows[0];
    assert.deepEqual(chart.orSummaryResult.rows, [
      { iata: 'LHR', packets_24h: '1', packets_7d: '2', active_observers: '1', observers: '2', last_packet_at: times.lhr },
      { iata: 'UNK', packets_24h: '1', packets_7d: '1', active_observers: '0', observers: '1', last_packet_at: times.unknown },
    ]);
    const hops = await client.query(`INSERT INTO mesh.packets
      (time,packet_hash,topic,network,hop_count,src_node_id) VALUES
      (NOW(),$1,'meshcore/test','ukmesh',12,$3),
      (NOW(),$2,'meshcore/test','ukmesh',7,NULL)
      RETURNING is_private`, [key('6'), key('7'), key('8')]);
    assert.deepEqual(hops.rows.map(row => row.is_private), [true, false]);
    await client.query(`INSERT INTO mesh.packet_daily_stats
      (network,day,max_hop_count,max_hop_hash,max_hop_seen_at)
      VALUES ('ukmesh',CURRENT_DATE,12,$1,NOW())`, [key('6')]);
    const current = await repository.fetchStatsSummary('ukmesh', undefined);
    assert.equal(Number(current.longestHopCount.rows[0]?.count), 7);
    assert.equal(current.longestHopCount.rows[0]?.hash, key('7'));
    await client.query(`INSERT INTO mesh.packets(time,packet_hash,topic,network,hop_count) VALUES
      (NOW()-INTERVAL '3 minutes',$1,'meshcore/test','northeast',9),
      (NOW()-INTERVAL '2 minutes',$2,'meshcore/test','teesside',9),
      (NOW(),$3,'meshcore-test/test','test',15),
      (NOW()-INTERVAL '32 days',$4,'meshcore/test','ukmesh',16)`,
    [key('3'), key('4'), key('5'), key('9')]);
    const historical = await repository.fetchStatsSummary('ukmesh', undefined);
    assert.deepEqual(historical.longestHopCount.rows, [{ count: 9, hash: key('4') }]);
    const testNetwork = await repository.fetchStatsSummary('test', undefined);
    assert.deepEqual(testNetwork.longestHopCount.rows, [{ count: 15, hash: key('5') }]);


    const aliasChart = await repository.fetchChartsData('ukmesh', key('B'), generation);
    assert.deepEqual(aliasChart.orSummaryResult.rows.map(({ iata, packets_7d, observers }) => [iata, packets_7d, observers]),
      [['LHR', '1', '1'], ['UNK', '1', '1']]);

    await t.test('a cold chart projects current paths without touching the durable facts', async (t) => {
      t.mock.timers.enable({ apis: ['Date'], now: Date.now() });
      await client.query('DELETE FROM mesh.multibyte_path_facts');
      await client.query('DELETE FROM mesh.multibyte_path_fact_state');
      await client.query(`INSERT INTO mesh.packet_paths
        (time, packet_hash, topic, network, observation_id, path_hashes, path_hash_size_bytes, hop_count, src_node_id)
        SELECT NOW() - age::interval, hash, topic, network, gen_random_uuid(), hops, 2, cardinality(hops),
            CASE WHEN hash = 'private-source' THEN $1::text END
        FROM (VALUES
          ('1 minute', 'outside', 'meshcore/LHR/a/packets', 'test', ARRAY['7777','FFFF']),
          ('2 minutes', 'excluded-topic', 'meshcore-test/LHR/a/packets', 'ukmesh', ARRAY['7777','FFFF']),
          ('3 minutes', 'private-source', 'meshcore/LHR/a/packets', 'ukmesh', ARRAY['7777','8888']),
          ('4 minutes', 'latest-public', 'meshcore/LHR/a/packets', 'northeast', ARRAY['7777','FFFF']),
          ('5 minutes', 'unresolved', 'meshcore/LHR/a/packets', 'ukmesh', ARRAY['1111','FFFF']),
          ('2 days', 'older-public', 'meshcore/LHR/a/packets', 'ukmesh', ARRAY['7777','FFFF'])
        ) fixture(age, hash, topic, network, hops)`, [key('8')]);
      let projections = 0;
      const workerQuery: DatabaseQueryFn = async (sql, params) => {
        assert.doesNotMatch(sql, /INSERT INTO mesh\.multibyte_path_fact/);
        if (sql.includes('projection_budget')) projections++;
        await client.query('SET LOCAL ROLE meshcore_worker');
        try { return await client.query(sql, params); }
        finally { await client.query('RESET ROLE'); }
      };
      const coldRepository = createStatsRepository({
        query: (sql, params) => client.query(sql, params), backfillQuery: workerQuery, networkFilters,
      });
      const countFacts = async () => (await client.query('SELECT COUNT(*)::int AS total FROM mesh.multibyte_path_facts')).rows[0].total;
      const rowsBefore = await countFacts();
      const cold = await coldRepository.fetchChartsData('ukmesh', undefined, generation);
      assert.equal(projections, 1);
      assert.equal(await countFacts(), rowsBefore);
      assert.equal((await client.query('SELECT COUNT(*)::int AS n FROM mesh.multibyte_path_fact_state')).rows[0].n, 0);
      const persisted = await repository.fetchChartsData('ukmesh', undefined, generation);
      assert.deepEqual(cold.multibyteSummaryResult.rows, persisted.multibyteSummaryResult.rows);
      assert.deepEqual(cold.pathDecodeTrendResult.rows, persisted.pathDecodeTrendResult.rows);
      const summary = cold.multibyteSummaryResult.rows[0];
      assert.equal(summary?.latest_multibyte_hash, 'latest-public');
      assert.equal(summary?.latest_fully_decoded_hash, 'latest-public');
      assert.equal(summary?.multibyte_packets_24h, '2');
    });
  } finally {
    await client.query('ROLLBACK');
    client.release();
  }
});
