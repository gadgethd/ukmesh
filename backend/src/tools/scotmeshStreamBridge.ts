import mqtt, { type MqttClient } from 'mqtt';
import pg from 'pg';
import { withDeadline } from '../platform/deadline.js';
import {
  OWNED_OBSERVERS_SQL,
  RECENT_OBSERVATION_SQL,
  parseScotmeshStreamEnvelope,
  type ScotmeshStreamEnvelope,
} from '../ingest/scotmeshStream.js';

/**
 * ScotMesh Stream -> UKMesh MQTT bridge.
 *
 * Subscribes to the public ScotMesh Stream (MeshCore observers across
 * Scotland and the Island of Ireland) and republishes each packet envelope
 * unchanged to the UKMesh broker under the same mctomqtt topic shape
 * (`meshcore/{IATA}/{OBSERVER_PUBLIC_KEY}/packets`). UKMesh's normal ingest
 * pipeline then decodes, stores and attributes the observations as UKMesh
 * data.
 *
 * Two guards keep the feed from duplicating what UKMesh already hears:
 *  - observers linked to a UKMesh owner account publish their own packets
 *    directly, so their stream copies are skipped;
 *  - an observation (observer + raw reception bytes) already held within the
 *    dedupe window is not published again.
 *
 * Usage: node dist/tools/scotmeshStreamBridge.js
 */

type BridgeConfig = {
  streamUrl: string;
  streamUsername: string;
  streamPassword: string;
  streamTopic: string;
  brokerUrl: string;
  brokerUsername: string;
  brokerPassword: string;
  database: {
    host: string;
    port: number;
    name: string;
    user: string;
    password: string;
  } | null;
  dedupeMinutes: number;
  ownersRefreshMs: number;
  publishTimeoutMs: number;
  statsIntervalMs: number;
  maxQueue: number;
  dryRun: boolean;
  clientId: string;
};

type BridgeStats = {
  received: number;
  invalid: number;
  skippedOwned: number;
  skippedSeen: number;
  forwarded: number;
  dryRun: number;
  failed: number;
  dropped: number;
};

function log(event: string, fields: Record<string, unknown> = {}): void {
  console.log(JSON.stringify({
    time: new Date().toISOString(),
    component: 'scotmesh-stream-bridge',
    event,
    ...fields,
  }));
}

function requireText(env: NodeJS.ProcessEnv, name: string): string {
  const value = String(env[name] ?? '').trim();
  if (!value) throw new Error(`Missing required environment variable: ${name}`);
  return value;
}

function boundedInteger(
  env: NodeJS.ProcessEnv,
  name: string,
  fallback: number,
  min: number,
  max: number,
): number {
  const raw = String(env[name] ?? '').trim();
  if (!raw) return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new Error(`${name} must be an integer between ${min} and ${max}`);
  }
  return value;
}

function readConfig(env: NodeJS.ProcessEnv = process.env): BridgeConfig {
  const configuredTopic = String(env['SCOTMESH_STREAM_TOPIC'] ?? '').trim();
  const dbPassword = String(env['SCOTMESH_BRIDGE_DB_PASSWORD'] ?? '').trim();
  return {
    streamUrl: String(env['SCOTMESH_STREAM_MQTT_URL'] ?? 'wss://stream.scotmesh.net/mqtt').trim(),
    streamUsername: requireText(env, 'SCOTMESH_STREAM_USERNAME'),
    streamPassword: requireText(env, 'SCOTMESH_STREAM_PASSWORD'),
    streamTopic: configuredTopic || 'meshcore/+/+/packets',
    brokerUrl: String(env['SCOTMESH_BRIDGE_BROKER_URL'] ?? 'mqtt://mosquitto:1883').trim(),
    brokerUsername: requireText(env, 'SCOTMESH_BRIDGE_MQTT_USERNAME'),
    brokerPassword: requireText(env, 'SCOTMESH_BRIDGE_MQTT_PASSWORD'),
    database: dbPassword ? {
      host: String(env['SCOTMESH_BRIDGE_DB_HOST'] ?? 'timescaledb').trim() || 'timescaledb',
      port: boundedInteger(env, 'SCOTMESH_BRIDGE_DB_PORT', 5432, 1, 65_535),
      name: String(env['SCOTMESH_BRIDGE_DB_NAME'] ?? 'meshcore').trim() || 'meshcore',
      user: String(env['SCOTMESH_BRIDGE_DB_USER'] ?? 'scotmesh_bridge').trim() || 'scotmesh_bridge',
      password: dbPassword,
    } : null,
    dedupeMinutes: boundedInteger(env, 'SCOTMESH_BRIDGE_DEDUPE_MINUTES', 10, 1, 1440),
    ownersRefreshMs: boundedInteger(env, 'SCOTMESH_BRIDGE_OWNERS_REFRESH_MS', 300_000, 10_000, 3_600_000),
    publishTimeoutMs: boundedInteger(env, 'SCOTMESH_BRIDGE_PUBLISH_TIMEOUT_MS', 15_000, 1_000, 120_000),
    statsIntervalMs: boundedInteger(env, 'SCOTMESH_BRIDGE_STATS_INTERVAL_MS', 60_000, 5_000, 3_600_000),
    maxQueue: boundedInteger(env, 'SCOTMESH_BRIDGE_MAX_QUEUE', 2_000, 1, 100_000),
    dryRun: String(env['SCOTMESH_BRIDGE_DRY_RUN'] ?? '').trim().toLowerCase() === 'true',
    clientId: String(env['SCOTMESH_BRIDGE_CLIENT_ID'] ?? 'ukmesh-scotmesh-bridge').trim() || 'ukmesh-scotmesh-bridge',
  };
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => { setTimeout(resolve, ms); });
}

async function run(): Promise<void> {
  const config = readConfig();
  const stats: BridgeStats = {
    received: 0, invalid: 0, skippedOwned: 0, skippedSeen: 0,
    forwarded: 0, dryRun: 0, failed: 0, dropped: 0,
  };
  const pool = config.database
    ? new pg.Pool({
        host: config.database.host,
        port: config.database.port,
        database: config.database.name,
        user: config.database.user,
        password: config.database.password,
        max: 1,
        connectionTimeoutMillis: 5_000,
        query_timeout: 5_000,
      })
    : null;
  if (!pool) log('database_dedupe_disabled');
  let ownedObservers = new Set<string>();
  let lastDatabaseErrorAt = 0;
  let databaseDegradedUntil = 0;
  const databaseBackoffMs = 30_000;

  function noteDatabaseError(error: unknown): void {
    const now = Date.now();
    if (now - lastDatabaseErrorAt < 60_000) return;
    lastDatabaseErrorAt = now;
    log('database_error', { error: errorMessage(error) });
  }

  async function refreshOwnedObservers(): Promise<void> {
    if (!pool) return;
    try {
      const result = await pool.query<{ node_id: string }>(OWNED_OBSERVERS_SQL);
      ownedObservers = new Set(
        result.rows
          .map((row) => String(row.node_id ?? '').trim().toUpperCase())
          .filter((value) => value.length > 0),
      );
      log('owned_observers_refreshed', { count: ownedObservers.size });
    } catch (error) {
      noteDatabaseError(error);
    }
  }

  async function alreadyObserved(envelope: ScotmeshStreamEnvelope): Promise<boolean> {
    if (!pool) return false;
    if (Date.now() < databaseDegradedUntil) return false;
    try {
      const result = await pool.query(RECENT_OBSERVATION_SQL, [
        envelope.observerKey,
        config.dedupeMinutes,
        envelope.rawHex,
      ]);
      databaseDegradedUntil = 0;
      return (result.rowCount ?? 0) > 0;
    } catch (error) {
      // Fail open: a dedupe lookup outage must not stop the feed, and a slow
      // database must not stall the queue behind a timeout per message.
      // UKMesh ingest still re-checks observation identity before inserting.
      databaseDegradedUntil = Date.now() + databaseBackoffMs;
      noteDatabaseError(error);
      return false;
    }
  }

  let publisherSequence = 0;

  function createBrokerClient(): MqttClient {
    publisherSequence += 1;
    let lastState = '';
    let lastErrorAt = 0;
    const note = (state: string): void => {
      if (state === lastState) return;
      lastState = state;
      log(`broker_${state}`);
    };
    const client = mqtt.connect(config.brokerUrl, {
      username: config.brokerUsername,
      password: config.brokerPassword,
      clientId: `${config.clientId}-publisher-${publisherSequence}`,
      reconnectPeriod: 5_000,
      connectTimeout: 30_000,
    });
    client.on('connect', () => note('connected'));
    client.on('close', () => note('disconnected'));
    client.on('error', (error) => {
      const now = Date.now();
      if (now - lastErrorAt < 60_000) return;
      lastErrorAt = now;
      log('broker_error', { error: error.message });
    });
    return client;
  }

  let brokerClient = createBrokerClient();

  function resetBrokerClient(): void {
    const previous = brokerClient;
    brokerClient = createBrokerClient();
    void previous.endAsync(true).catch(() => undefined);
  }

  let shuttingDown = false;

  async function publish(envelope: ScotmeshStreamEnvelope): Promise<void> {
    let lastError: unknown;
    for (let attempt = 1; attempt <= 2; attempt += 1) {
      if (shuttingDown) throw new Error('BRIDGE_SHUTTING_DOWN');
      try {
        await withDeadline(
          brokerClient.publishAsync(envelope.topic, envelope.payload, { qos: 1, retain: false }),
          config.publishTimeoutMs,
          'SCOTMESH_BRIDGE_PUBLISH',
        );
        return;
      } catch (error) {
        lastError = error;
        // A timed-out QoS-1 PUBACK may mean a silently dead connection: drop
        // the client so the retry starts on a fresh transport.
        resetBrokerClient();
        await delay(500 * attempt);
      }
    }
    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }

  async function forward(envelope: ScotmeshStreamEnvelope): Promise<void> {
    if (await alreadyObserved(envelope)) {
      stats.skippedSeen += 1;
      return;
    }
    if (config.dryRun) {
      stats.dryRun += 1;
      return;
    }
    try {
      await publish(envelope);
      stats.forwarded += 1;
    } catch (error) {
      stats.failed += 1;
      log('publish_failed', { topic: envelope.topic, error: errorMessage(error) });
    }
  }

  const queue: ScotmeshStreamEnvelope[] = [];
  let draining = false;

  async function drainQueue(): Promise<void> {
    if (draining) return;
    draining = true;
    try {
      while (queue.length > 0) {
        const envelope = queue.shift()!;
        await forward(envelope);
      }
    } finally {
      draining = false;
    }
  }

  function accept(topic: string, payload: Buffer): void {
    stats.received += 1;
    const envelope = parseScotmeshStreamEnvelope(topic, payload);
    if (!envelope) {
      stats.invalid += 1;
      return;
    }
    if (ownedObservers.has(envelope.observerKey)) {
      stats.skippedOwned += 1;
      return;
    }
    if (queue.length >= config.maxQueue) {
      stats.dropped += 1;
      return;
    }
    queue.push(envelope);
    void drainQueue();
  }

  const streamClient = mqtt.connect(config.streamUrl, {
    username: config.streamUsername,
    password: config.streamPassword,
    clientId: config.clientId,
    clean: false,
    reconnectPeriod: 5_000,
    connectTimeout: 30_000,
  });
  let lastStreamErrorAt = 0;
  streamClient.on('connect', () => {
    log('stream_connected');
    streamClient.subscribe(config.streamTopic, { qos: 1 }, (error, granted) => {
      if (error) log('stream_subscribe_failed', { error: error.message });
      else log('stream_subscribed', { topic: config.streamTopic, qos: granted?.[0]?.qos ?? null });
    });
  });
  streamClient.on('close', () => log('stream_disconnected'));
  streamClient.on('error', (error) => {
    const now = Date.now();
    if (now - lastStreamErrorAt < 60_000) return;
    lastStreamErrorAt = now;
    log('stream_error', { error: error.message });
  });
  streamClient.on('message', (topic, payload) => accept(topic, payload));

  await refreshOwnedObservers();
  const ownersTimer = setInterval(() => { void refreshOwnedObservers(); }, config.ownersRefreshMs);
  ownersTimer.unref();
  const statsTimer = setInterval(() => log('stats', {
    ...stats,
    queued: queue.length,
    ownedObservers: ownedObservers.size,
  }), config.statsIntervalMs);
  statsTimer.unref();

  async function shutdown(signal: string): Promise<void> {
    if (shuttingDown) return;
    shuttingDown = true;
    log('shutdown', { signal, queued: queue.length });
    clearInterval(ownersTimer);
    clearInterval(statsTimer);
    await streamClient.endAsync(false).catch(() => undefined);
    const deadline = Date.now() + 10_000;
    while ((queue.length > 0 || draining) && Date.now() < deadline) await delay(200);
    await brokerClient.endAsync(false).catch(() => undefined);
    if (pool) await pool.end().catch(() => undefined);
    process.exit(0);
  }

  process.once('SIGTERM', () => { void shutdown('SIGTERM'); });
  process.once('SIGINT', () => { void shutdown('SIGINT'); });
}

run().catch((error: unknown) => {
  console.error(`[scotmesh-bridge] fatal: ${errorMessage(error)}`);
  process.exitCode = 1;
});
