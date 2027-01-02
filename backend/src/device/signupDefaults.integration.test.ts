import assert from 'node:assert/strict';
import test from 'node:test';
import { fixture, skip } from '../../test/deviceFixture.js';

test('two newly activated owners each have one private device and separate portal grants', { skip }, async t => {
  const { sql, auth, register, brokerRequests } = await fixture(t);
  const registrations = [
    ['first-owner', await register('first-owner')],
    ['second-owner', await register('second-owner')],
  ] as const;

  for (const [name, device] of registrations) {
    assert.deepEqual(await auth.getOwnerNodeIdsForUsername(name), [device.key]);
    const result = await sql.query(
      `SELECT a.login_method, n.publishing_method, d.state, d.trusted_at
       FROM core.owner_accounts a
       JOIN core.owner_account_nodes n USING (mqtt_username)
       JOIN core.device_observers d USING (node_id)
       WHERE a.mqtt_username = $1`,
      [name],
    );
    assert.deepEqual(result.rows, [{
      login_method: 'argon2id', publishing_method: 'device', state: 'registered', trusted_at: null,
    }]);
  }
  assert.deepEqual([...new Set(brokerRequests)], ['/username-available']);
});
