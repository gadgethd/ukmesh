import assert from 'node:assert/strict';
import test from 'node:test';
import { fixture, identity, skip } from '../../test/deviceFixture.js';
import { day, matchAllowance } from './config.js';

test('24-hour assessments use rolling union, independent witnesses and a persisted watermark', { skip }, async t => {
  const { sql, config, auth } = await fixture(t);
  const { assess, evidence, maintainEvidence, shortfalls } = await import('./assessment.js');
  const { incident } = await import('./evidence.js');
  const first = Date.UTC(2026,9,1);
  const at = (n: number, offset = 0) => new Date(first+day*n+offset);
  const alice = identity().key;
  const bob = identity().key;
  const same = identity().key;
  const immature = identity().key;
  for (const [key, owner] of [[alice,'alice'],[bob,'bob'],[same,'owner'],[immature,'immature']] as const) {
    await sql.query("INSERT INTO core.owner_accounts(mqtt_username) VALUES ($1)",[owner]);
    await sql.query(`INSERT INTO core.owner_account_nodes(node_id,mqtt_username,verified_at,verification_method)
      VALUES ($1,$2,$3,'operator-database')`,[key,owner,at(-1)]);
  }
  await sql.query("UPDATE core.owner_account_nodes SET publishing_method='device',verification_method='usb-proof' WHERE node_id=$1",[immature]);
  await sql.query(`INSERT INTO core.device_observers(node_id,mqtt_username,state,iata,trusted_at,witness_at)
    VALUES ($1,'immature','trusted','LHR',$2,$3)`,[immature,at(0),at(7)]);
  async function candidate(anchor = at(0)) {
    const id = identity().key;
    await sql.query(`INSERT INTO core.owner_account_nodes(node_id,mqtt_username,verified_at,verification_method,publishing_method)
      VALUES ($1,'owner',$2,'usb-proof','device')`, [id,at(-1)]);
    await sql.query(`INSERT INTO core.device_observers(node_id,mqtt_username,iata,registered_at,first_rx_at,next_check,state)
      VALUES ($1,'owner','LHR',$2,$2,$2::timestamptz+interval '24 hours','probation')`,[id,anchor]);
    return id;
  }
  let seed = 0;
  async function populate(key: string, n=100, matches=30, hours=6, owners=2, when=at(0), offset=0, salt=++seed) {
    const ids = Array.from({length:n}, (_,i) => Buffer.from((i+salt*1000).toString(16).padStart(64,'0'),'hex'));
    const times = ids.map((_,i) => new Date(when.getTime()+i%hours*3_600_000+Math.floor(i/hours)*1000));
    await sql.query(`INSERT INTO core.device_receipts(network,node_id,packet_id,received_at)
      SELECT 'test',$1,* FROM unnest($2::bytea[],$3::timestamptz[]) ON CONFLICT DO NOTHING`,[key,ids,times]);
    const witnesses = ids.slice(0,matches).map((_,i) => i%owners ? bob : alice);
    await sql.query(`INSERT INTO core.device_witnesses(network,node_id,packet_id,received_at,mqtt_username)
      SELECT 'test',* FROM unnest($1::text[],$2::bytea[],$3::timestamptz[],$4::text[]) ON CONFLICT DO NOTHING`,
    [witnesses,ids.slice(0,matches),times.slice(0,matches).map(d => new Date(d.getTime()+offset)),
      witnesses.map(k=>k===bob?'bob':'alice')]);
    return { ids,times };
  }
  const totals = (key: string, days = 1) => auth.withEnrollmentTransaction(async client =>
    (await evidence(client,key,'owner',at(0),at(days))).totals);
  const get = async (key: string) => (await sql.query('SELECT * FROM core.device_observers WHERE node_id=$1',[key])).rows[0];
  const complete = (until: Date) => sql.query(`INSERT INTO core.device_watermark(source,complete_through)
    VALUES ('legacy',$1),('signed',$1) ON CONFLICT (source) DO UPDATE SET complete_through=$1`,[until]);
  await t.test('thresholds and independent shortfalls including serious incidents and ±30s', async () => {
    for (const [n,m,h,o,offset,reason] of [
      [99,30,6,2,0,'volume'],[100,29,6,2,0,'overlap'],[100,30,5,2,0,'hours'],[100,30,6,1,0,'owners'],
      [100,30,6,2,-30001,'overlap'],[100,30,6,2,30001,'overlap'],[100,30,6,2,30000,''],[100,30,6,2,-30000,''],
    ] as const) {
      const key = await candidate();
      await populate(key,n,m,h,o,at(0),offset);
      const problems = shortfalls(await totals(key));
      if (reason) assert.ok(problems.includes(reason));
      else assert.deepEqual(problems,[]);
    }
    const key = await candidate();
    await populate(key);
    await auth.withEnrollmentTransaction(c=>incident(c,key,'copied',true,at(.5)));
    assert.deepEqual(shortfalls(await totals(key)),['incident']);
  });
  await t.test('duplicates, same owner, immature and revoked witnesses, and the half-open boundary', async () => {
    const key = await candidate();
    const { ids,times } = await populate(key,100,30);
    await sql.query(`INSERT INTO core.device_receipts VALUES ('test',$1,$2,$3),('test',$4,$2,$5)`,
    [ids[0],key,at(0,3),Buffer.alloc(32,250),at(1)]);
    for (const [id,name] of [[same,'owner'],[immature,'immature']] as const) {
      await sql.query(`INSERT INTO core.device_witnesses(network,node_id,mqtt_username,packet_id,received_at,source)
        VALUES ('test',$1,$2,$3,$4,$5)`,[id,name,ids[44],times[44],id===immature?'signed':'legacy']);
    }
    assert.deepEqual(await totals(key),{ distinct:100,matched:30,owners:2,hours:6,serious:0 });
    await sql.query('UPDATE core.owner_account_nodes SET revoked_at=$2 WHERE node_id=$1',[bob,at(.75)]);
    assert.equal((await totals(key)).owners,1);
    await sql.query('UPDATE core.owner_account_nodes SET revoked_at=NULL WHERE node_id=$1',[bob]);
    assert.equal((await totals(key,2)).distinct,101);
    await sql.query(`INSERT INTO core.owner_account_nodes(node_id,mqtt_username,verified_at,verification_method)
      VALUES ($1,'alice',$2,'operator-config')`,[bob,at(-1)]);
    assert.equal((await totals(key)).owners,1,'ambiguous current attribution');
    await sql.query("DELETE FROM core.owner_account_nodes WHERE node_id=$1 AND mqtt_username='alice'",[bob]);
    await sql.query("UPDATE core.device_observers SET witness_at=$2 WHERE node_id=$1",[immature,at(0)]);
    assert.equal((await totals(key)).owners,3,'mature signed witness');
    await sql.query("UPDATE core.device_observers SET state='quarantined' WHERE node_id=$1",[immature]);
    assert.equal((await totals(key)).owners,2,'quarantined witness excluded at decision');
  });
  await t.test('midnight start, no early judgement, racing workers and no backdated approval', async () => {
    const key = await candidate();
    await populate(key);
    assert.equal(await assess(config,at(1,matchAllowance)),0);
    await complete(at(1,matchAllowance-1));
    assert.equal(await assess(config,at(1,matchAllowance)),0);
    await complete(at(1,matchAllowance));
    assert.equal(await assess(config,at(1,matchAllowance-1)),0);
    const now = at(1,300_000);
    await Promise.all([assess(config,now),assess(config,now)]);
    const row = await get(key);
    assert.equal(row.state,'trusted');
    assert.equal(+row.trusted_at,+now);
    assert.equal(+row.witness_at,+at(8,300_000));
    assert.equal((await sql.query('SELECT FROM core.device_windows WHERE node_id=$1',[key])).rowCount,1);
    assert.equal(await assess(config,now),0);
  });
  await t.test('slow rural pass and automatic qualification after seven days in private review', async () => {
    const rural = await candidate();
    const quiet = await candidate();
    const isolated = await candidate();
    await populate(rural,37,29,4);
    await populate(rural,51,42,5,2,at(1));
    await populate(rural,12,0,1,2,at(2));
    await populate(quiet,12,0);
    await populate(isolated,151,8);
    await complete(at(8,matchAllowance));
    await assess(config,at(7,matchAllowance));
    const windows = (await sql.query('SELECT outcome,totals FROM core.device_windows WHERE node_id=$1 ORDER BY end_at',[rural])).rows;
    assert.deepEqual(windows.map(row=>row.outcome),['extended','extended','approved']);
    assert.equal(windows[2].totals.distinct,100);
    for (const id of [isolated,quiet]) {
      assert.equal((await get(id)).state,'review');
      assert.equal(+(await get(id)).next_check,+at(8));
    }
    assert.equal((await totals(quiet,8)).distinct,0);
    await assess(config,at(8,matchAllowance));
    assert.equal(+(await get(quiet)).next_check,+at(9));
    // A quiet site can qualify later without an operator action.
    await populate(isolated,100,30,6,2,at(8));
    await complete(at(9,matchAllowance));
    await assess({ ...config, operator:false },at(9,matchAllowance));
    assert.equal((await get(isolated)).state,'trusted');
    assert.equal((await get(quiet)).state,'review');
    await maintainEvidence(at(9,matchAllowance));
    assert.equal((await sql.query('SELECT FROM core.device_receipts WHERE node_id=$1',[quiet])).rowCount,0);
    assert.equal((await sql.query('SELECT FROM core.device_windows WHERE node_id=$1',[quiet])).rowCount,9);
  });
  await t.test('disabled promotion and incomplete evidence never qualify', async () => {
    const key = await candidate(at(9));
    await populate(key,100,30,6,2,at(9));
    await complete(at(11,matchAllowance));
    await assess({ ...config,promotion:false },at(10,matchAllowance));
    assert.equal((await get(key)).state,'probation');
    await sql.query('UPDATE core.device_watermark SET lost_through=$1',[at(10)]);
    await assess(config,at(11,matchAllowance));
    assert.equal((await get(key)).state,'probation');
    const rows = (await sql.query('SELECT reasons FROM core.device_windows WHERE node_id=$1 ORDER BY end_at',[key])).rows;
    assert.deepEqual(rows.map(r=>r.reasons),[['manual_only'],['incomplete']]);
  });
});
