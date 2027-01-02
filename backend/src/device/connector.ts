import { withEnrollmentTransaction as transaction } from '../owner/ownerAuth.js';
import { assess, maintainEvidence } from './assessment.js';
import { DeviceError, type DeviceConfig } from './config.js';
import { advance, legacyIndex, routeSigned } from './evidence.js';
import { gauges, outcomes } from './metrics.js';
import { relayClient, relaySecret, relayTopic, unseal } from './relay.js';
import type { Accepted } from './wire.js';

export function startConnector(config: DeviceConfig, publish: (packet: Accepted) => Promise<void>, legacyReady: () => boolean, legacyThrough = Date.now) {
  if (!config.transport) throw new DeviceError('disabled');
  const secret = relaySecret('SEAL');
  const client = relayClient('connector');
  const legacy = legacyIndex(config);
  let live = false;
  let processing: Promise<unknown> | undefined;
  let gap: number | undefined;
  let legacyInterrupted = false;
  let closing = false;
  let worker: Promise<void> | undefined;

  client.on('connect', () => {
    void client.subscribeAsync(relayTopic, { qos: 1 }).then(grants => {
      if (gap) gap=Date.now();
      live = grants.length === 1 && grants[0]!.qos === 1;
      if (!live) client.stream.destroy();
    }).catch(() => client.stream.destroy());
  });
  client.on('close', () => { if (live) gap=Date.now(); live = false; });
  // MQTT.js serialises handleMessage and waits for done before PUBACK.
  client.handleMessage = (packet, done) => {
    processing = (async () => {
      if (closing || packet.topic !== relayTopic || packet.retain || packet.dup || packet.qos !== 1
        || !Buffer.isBuffer(packet.payload)) throw new DeviceError('relay_frame');
      const event = unseal(secret, packet.payload);
      await routeSigned(event, config, publish);
    })().catch(error => {
      if (!(error instanceof DeviceError) || error.category === 'delay') gap = Date.now();
      outcomes.inc({ operation: 'connector', outcome: error instanceof DeviceError ? error.category : 'unavailable' });
    }).finally(() => { processing = undefined; done(); });
  };

  // Receipts older than 30s are refused before routing. Stay behind that
  // admission horizon even when delivery is currently idle.
  async function tick() {
    const now = Date.now();
    const through = now-30_001;
    gauges.set({ measurement: 'legacy_connected' }, Number(legacyReady()));
    gauges.set({ measurement: 'connector_connected' }, Number(live));
    if (legacyReady()) {
      await legacy.flush(Math.min(through,legacyThrough()),legacyInterrupted ? now : undefined);
      legacyInterrupted=false;
    } else if (legacy.started) legacyInterrupted=true;
    // Await the specific message in progress when tick started. New arrivals
    // cannot have an admissible receipt older than the chosen horizon.
    await processing;
    if (live) {
      const lost = gap;
      await transaction(client => advance(client,'signed',through,lost));
      if (lost === gap) gap = undefined;
    }
  }
  let ticking = false;
  function flush() {
    if (ticking || closing) return;
    ticking = true;
    void tick().catch(() => outcomes.inc({ operation: 'watermark', outcome: 'error' })).finally(() => { ticking = false; });
  }
  function run() {
    if (worker || closing) return;
    worker = (async () => {
      await assess(config);
      await maintainEvidence(new Date());
    })().catch(() => outcomes.inc({ operation: 'worker', outcome: 'error' })).finally(() => { worker = undefined; });
  }
  const pulse = setInterval(flush, 1000);
  const schedule = setInterval(run, 300_000);
  pulse.unref(); schedule.unref(); run();
  return {
    observe: legacy.observe,
    get ready() { return live; },
    async close() {
      closing = true;
      clearInterval(pulse); clearInterval(schedule);
      await client.endAsync(true);
      await processing;
      await worker;
      if (legacyReady()) await legacy.flush(Math.min(Date.now()-30_001,legacyThrough()));
    },
  };
}
