import assert from 'node:assert/strict';
import test from 'node:test';
import { MeshCoreDecoder } from '@michaelhart/meshcore-decoder';
import { connectFrame, fixture, identity, publishFrame, skip } from '../../test/deviceFixture.js';
import { day, matchAllowance } from './config.js';

// The SQL boundary tests seed evidence sets directly. Here the same threshold
// must be reachable via actual signed admission, both decoder paths and the
// private/public routing gate. Only receipt and assessment times are advanced.
test('decoded RX from two independent routes qualifies automatically and never backfills private traffic',
  { skip }, async t => {
    const { sql, config, auth, register } = await fixture(t);
    const { admit, disconnect } = await import('./sessions.js');
    const { routeSigned, legacyIndex, advance } = await import('./evidence.js');
    const { assess } = await import('./assessment.js');
    const { decodePacketCompat } = await import('../mqtt/decodePacket.js');
    const device = await register('field-trial');
    const legacy = legacyIndex(config);
    const witnesses = [identity().key, identity().key];
    for (const [i, key] of witnesses.entries()) {
      const owner = 'reference-' + i;
      await sql.query('INSERT INTO core.owner_accounts(mqtt_username) VALUES ($1)', [owner]);
      await sql.query(`INSERT INTO core.owner_account_nodes(node_id,mqtt_username,verified_at,verification_method)
        VALUES ($1,$2,now(),'operator-database')`, [key, owner]);
    }
    const session = await admit(connectFrame(device), config);
    const published: string[] = [];
    const first = (Math.floor(Date.now() / day) + 1) * day + 60_000;
    const decision = first + day + matchAllowance;
    const decoder = MeshCoreDecoder.createKeyStore({ channelSecrets: [] });
    let sequence = 0;
    function receive(raw: string, receivedAt: number, deliveredAt = receivedAt) {
      const packet = publishFrame(device.key, { raw, hash: 'same-untrusted-hash' });
      return routeSigned({
        key: device.key, session: session.id, iata: session.iata, sequence: ++sequence, receivedAt,
        topic: packet.topic, payload: String(packet.payload),
      }, config, async accepted => {
        published.push(JSON.parse(accepted.payload.toString()).raw);
      }, deliveredAt);
    }
    for (let i = 0; i < 100; i++) {
      const at = first + Math.floor(i * 6 / 100) * 3_600_000 + i * 1000;
      const payload = (0x40000000 + i).toString(16).toUpperCase();
      assert.equal(await receive('0D00' + payload, at), false);
      if (i === 0) assert.equal(await receive('0D01AB' + payload, at + 100), false);
      if (i % 10 < 3) {
        // The established path heard the same content after two hops. Use
        // both exact edges of the allowed interval, including before T0.
        const decoded = decodePacketCompat('0D02C0DE' + payload, decoder);
        assert.ok(decoded.metadataValid && decoded.canonicalPacketId);
        legacy.observe({ key: witnesses[i % 2]!, packetId: decoded.canonicalPacketId,
          at: at + (i % 2 ? matchAllowance : -matchAllowance) });
      }
    }
    const state = async () => (await sql.query(`SELECT state,first_rx_at,next_check,trusted_at,witness_at
      FROM core.device_observers WHERE node_id=$1`, [device.key])).rows[0];
    const privateState = await state();
    assert.equal(privateState.state, 'probation');
    assert.equal(+privateState.first_rx_at, first);
    assert.equal(+privateState.next_check, first + day);
    assert.equal(await assess(config, new Date(decision)), 0);
    await legacy.flush(decision);
    await auth.withEnrollmentTransaction(client => advance(client, 'signed', decision));
    assert.equal(await assess(config, new Date(decision - 1)), 0);
    assert.deepEqual(published, []);
    assert.equal(await assess(config, new Date(decision)), 1);
    const approved = await state();
    assert.equal(approved.state, 'trusted');
    assert.equal(+approved.trusted_at, decision);
    assert.equal(+approved.witness_at, decision + 7 * day);
    const window = await sql.query('SELECT totals,outcome FROM core.device_windows WHERE node_id=$1', [device.key]);
    assert.deepEqual(window.rows, [{ totals:{ distinct:100, matched:30, owners:2, hours:6, serious:0 }, outcome:'approved' }]);
    assert.equal(await assess(config, new Date(decision + 1)), 0);
    assert.equal(await receive('0D0000000001', decision - 1, decision + 5), false);
    assert.equal(await receive('0D0000000002', decision, decision + 5), false);
    assert.deepEqual(published, []);
    assert.equal(await receive('0D0000000003', decision + 1, decision + 5), true);
    assert.deepEqual(published, ['0D0000000003']);
    const sightings = async () => (await sql.query(
      'SELECT received_at FROM core.device_witnesses WHERE node_id=$1', [device.key])).rows;
    assert.deepEqual(await sightings(), []);
    assert.equal(await receive('0D0000000004', decision + 7 * day - 1), true);
    assert.deepEqual(await sightings(), []);
    assert.equal(await receive('0D0000000005', decision + 7 * day), true);
    assert.deepEqual(await sightings(), [{ received_at: new Date(decision + 7 * day) }]);
    await disconnect(session);
  });
