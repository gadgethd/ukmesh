// Separate process. No legacy broker, API listener, or general bridge here.
import { deviceConfig, DeviceError } from './config.js';
import { requireDeviceStore } from './store.js';
import { startGateway } from './gateway.js';
import { relayClient, relaySecret, relayTopic, seal } from './relay.js';
import { closeOwnerAuthDb } from '../owner/ownerAuth.js';
import { startMetricsServer, closeMetricsServer } from '../metricsServer.js';

export async function serveGateway(host: string, port: number) {
  const config = deviceConfig();
  if (!config.transport) throw new DeviceError('disabled');
  await requireDeviceStore();
  const secret = relaySecret('SEAL');
  const publisher = relayClient('gateway');
  const gateway = await startGateway({
    host, port, config, ready: () => publisher.connected,
    async publish(lease,packet,sequence,at) {
      if (!publisher.connected) throw new DeviceError('relay_offline');
      const bytes = seal(secret,lease,packet,sequence,at);
      await publisher.publishAsync(relayTopic, bytes, { qos: 1, retain: false });
    },
  });
  publisher.on('close', () => gateway.disconnectAll());
  return {
    port: gateway.port,
    get ready() { return gateway.healthy && publisher.connected; },
    get healthy() { return gateway.healthy; },
    async close() { await gateway.close(); await publisher.endAsync(true); },
  };
}

if (import.meta.main) {
  const gateway = await serveGateway(process.env['UKMESH_DEVICE_HOST'] ?? '127.0.0.1', 9083);
  startMetricsServer(9091,process.env['METRICS_HOST'] ?? '127.0.0.1');
  let stopping = false;
  async function stop(code: number) {
    if (stopping) return;
    stopping = true;
    setTimeout(() => process.exit(1),10_000).unref();
    await gateway.close();
    await closeOwnerAuthDb();
    await closeMetricsServer();
    process.exit(code);
  }
  setInterval(() => { if (!gateway.healthy) void stop(1); }, 2000).unref();
  for (const sig of ['SIGTERM','SIGINT']) process.once(sig, () => void stop(0));
}
