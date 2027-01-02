import { once } from 'node:events';
import { isIP } from 'node:net';
import { WebSocket, WebSocketServer } from 'ws';
import { listenForDeviceDisconnects } from '../owner/ownerAuth.js';
import { DeviceError, type DeviceConfig } from './config.js';
import { gauges, outcomes } from './metrics.js';
import { admit, Budget, disconnect, refresh, type Lease } from './sessions.js';
import { frame, maxFrame, validatePublish, type Accepted } from './wire.js';

type Gateway = {
  host: string; port: number; config: DeviceConfig; ready(): boolean;
  publish(lease: Lease, packet: Accepted, sequence: number, receivedAt: number): Promise<void>;
};

export async function startGateway({ host, port, config, ready, publish }: Gateway) {
  if (!config.transport) throw new DeviceError('disabled');
  const auth = new Budget(1024);
  const traffic = new Budget(4096);
  const sockets = new Map<string, WebSocket>();
  let healthy = true;
  let queued = 0;
  let authenticating = 0;
  const listener = await listenForDeviceDisconnects(id => sockets.get(id)?.terminate(), () => {
    healthy = false;
    for (const socket of sockets.values()) socket.terminate();
  });
  const wss = new WebSocketServer({
    host, port, path: '/mqtt-device', maxPayload: maxFrame, perMessageDeflate: false,
    verifyClient({ req }: { req: import('node:http').IncomingMessage }) {
      if (!healthy || !ready() || wss.clients.size >= config.sessions || req.url !== '/mqtt-device'
        || req.headers['sec-websocket-protocol'] !== 'mqtt') return false;
      try {
        auth.take('all', 300);
        // This port is private. Only the configured site proxy may supply a single real IP.
        const proxy = process.env['UKMESH_DEVICE_PROXY'];
        const remote = req.socket.remoteAddress;
        if (proxy && remote !== proxy) throw new DeviceError('proxy');
        const ip = proxy ? req.headers['x-real-ip'] : remote;
        if (typeof ip !== 'string' || !isIP(ip)) throw new DeviceError('proxy');
        auth.take('ip:' + ip, 30);
        return true;
      } catch (error) {
        outcomes.inc({ operation:'upgrade',outcome:error instanceof DeviceError ? error.category : 'unavailable' });
        return false;
      }
    },
  });
  wss.on('connection', socket => {
    let lease: Lease | undefined;
    let expiry: NodeJS.Timeout | undefined;
    let pending = 0;
    let seq = 0;
    let last = Date.now();
    let work = Promise.resolve();
    let refreshing = false;
    let closed = false;
    const fail = (error: unknown) => {
      if (closed) return;
      outcomes.inc({ operation: lease ? 'publish' : 'authenticate', outcome: error instanceof DeviceError ? error.category : 'unavailable' });
      closed = true;
      if (!lease && socket.readyState === WebSocket.OPEN) socket.close(1008);
      else socket.terminate();
    };
    const timer = setInterval(() => {
      if (!healthy || !ready() || Date.now()-last > (lease ? 90_000 : 10_000)) { fail(new DeviceError('timeout')); return; }
      if (lease && !refreshing) {
        refreshing = true;
        void refresh(lease).catch(fail).finally(() => { refreshing = false; });
      }
    }, 5000);
    timer.unref();
    socket.on('error', fail);
    socket.on('close', () => {
      closed = true;
      clearInterval(timer);
      clearTimeout(expiry);
      if (lease) {
        sockets.delete(lease.id);
        gauges.set({ measurement: 'sessions' }, sockets.size);
        void disconnect(lease).catch(() => outcomes.inc({ operation: 'disconnect', outcome: 'error' }));
      }
    });
    async function processMessage(bytes: Buffer, at: number) {
      if (closed) return;
      if (!ready() || !healthy) throw new DeviceError('relay_offline');
      const packet = frame(bytes);
      if (!lease) {
        if (packet.cmd !== 'connect' || authenticating >= 8) throw new DeviceError('connect');
        authenticating++;
        let admitted;
        try { admitted = await admit(packet, config); }
        finally { authenticating--; }
        if (closed) { await disconnect(admitted); return; }
        lease = admitted;
        if (lease.expiresAt) {
          expiry = setTimeout(() => fail(new DeviceError('expired')), Math.max(0, lease.expiresAt-Date.now()));
          expiry.unref();
        }
        sockets.set(lease.id, socket);
        gauges.set({ measurement: 'sessions' }, sockets.size);
        outcomes.inc({ operation: 'authenticate', outcome: 'accepted' });
        socket.send(Buffer.from([0x20,2,0,0]));
        return;
      }
      if (lease.expiresAt && Date.now() >= lease.expiresAt) throw new DeviceError('expired');
      if (packet.cmd === 'disconnect') { socket.close(); return; }
      traffic.take('key:' + lease.key, config.keyBudget, at);
      traffic.take('owner:' + lease.owner, config.ownerBudget, at);
      traffic.take('all', 12_000, at);
      if (packet.cmd === 'pingreq') { socket.send(Buffer.from([0xd0,0])); return; }
      if (packet.cmd !== 'publish') throw new DeviceError('forbidden');
      const accepted = await validatePublish(packet, lease.key, lease.iata, at);
      await publish(lease, accepted, ++seq, at);
    }
    socket.on('message', (data, binary) => {
      if (!binary || !Buffer.isBuffer(data) || queued >= 256 || pending >= 12 || closed) { fail(new DeviceError('capacity')); return; }
      const at = Date.now();
      last = at;
      queued++; pending++;
      work = work.then(() => processMessage(data, at)).catch(fail).finally(() => { queued--; pending--; });
    });
  });
  try { await once(wss, 'listening'); }
  catch (error) { await listener(); throw error; }
  return {
    port: (wss.address() as { port: number }).port,
    get healthy() { return healthy; },
    disconnectAll() { for (const ws of wss.clients) ws.terminate(); },
    async close() {
      healthy = false;
      for (const ws of wss.clients) ws.terminate();
      await new Promise<void>(resolve => wss.close(() => resolve()));
      await listener();
    },
  };
}
