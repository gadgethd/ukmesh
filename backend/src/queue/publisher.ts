import { once } from 'node:events';
import { observedPath } from './observedPath.js';
import { Redis } from 'ioredis';
import { getRedisPublisherOptions, getRedisUrl } from '../platform/config/redis.js';
import { RedisPublicationGate, RedisPublicationUnavailableError } from './publicationGate.js';
import { linkLiveAdmissionRefusals } from '../metrics/queue.js';
import {
  admitLinkV3Job,
  linkObservationIdentity,
  linkPhysicalIdentity,
  type LinkQueueAdmission,
} from './linkQueueV3.js';
const LINK_JOB_QUEUE = 'meshcore:link_jobs';
const LINK_QUEUE_V3_PRODUCER_ENABLED = (process.env['LINK_QUEUE_V3_PRODUCER_ENABLED'] ?? '1') === '1';

let pub: Redis | null = null;
let admissionClosed = false;
const publicationGate = new RedisPublicationGate();
const nextLiveRefusalWarning = new Map<string, number>();

export function reportLiveLinkAdmission(admission: LinkQueueAdmission | null): void {
  if (!admission || admission.jobId !== null) return;
  const reason = admission.status;
  linkLiveAdmissionRefusals.inc({ status: reason });
  const now = Date.now();
  if ((nextLiveRefusalWarning.get(reason) ?? 0) > now) return;
  nextLiveRefusalWarning.set(reason, now + 60_000);
  console.warn('[link-queue] live observation not admitted', reason);
}

async function boundedAdmission(
  publisher: Redis,
  bytes: number,
  admit: () => Promise<LinkQueueAdmission>,
): Promise<LinkQueueAdmission> {
  try {
    return await publicationGate.run(publisher, bytes, admit);
  } catch (error) {
    if (error instanceof RedisPublicationUnavailableError) {
      return { status: 'worker_unavailable', jobId: null };
    }
    throw error;
  }
}

function getPublisher(): Redis {
  if (admissionClosed) throw new Error('QUEUE_ADMISSION_CLOSED');
  if (pub) return pub;

  pub = new Redis(getRedisUrl(), getRedisPublisherOptions());
  pub.on('error', (e: Error) => console.error('[redis/queue-pub] error', e.message));
  return pub;
}

/** The publication gate rejects disconnected work. Start the connection once
 * before intake so the first qualifying route does not open it and get lost.
 * A Redis outage must not indefinitely block durable packet storage. */
export async function prepareQueuePublisher(signal: AbortSignal): Promise<void> {
  if (signal.aborted || admissionClosed) return;
  const publisher = getPublisher();
  if (publisher.status === 'ready') return;
  const deadline = AbortSignal.timeout(getRedisPublisherOptions().connectTimeout);
  await once(publisher, 'ready', { signal: AbortSignal.any([signal, deadline]) });
}

export function stopQueueAdmission(): void {
  admissionClosed = true;
}

export async function closeQueuePublisher(): Promise<void> {
  admissionClosed = true;
  if (!pub) return;
  const publisher = pub;
  pub = null;
  try {
    await publisher.quit();
  } finally {
    publisher.disconnect();
  }
}

/** Push a link observation job for a received packet with relay path data. */
export function queueLinkJob(
  packetHash: string,
  rxNodeId: string,
  srcNodeId: string | undefined,
  pathHashes: string[],
  hopCount: number | undefined,
  pathHashSizeBytes: number | undefined,
  routeType: number | null | undefined,
  generation?: string,
): Promise<LinkQueueAdmission | null> {
  if (admissionClosed) return Promise.resolve({ status: 'worker_unavailable', jobId: null });
  if (!observedPath(routeType, pathHashes, hopCount, pathHashSizeBytes)) return Promise.resolve(null);
  const publisher = getPublisher();
  const bytes = Buffer.byteLength(JSON.stringify([packetHash, rxNodeId, srcNodeId, pathHashes, generation]));
  return boundedAdmission(publisher, bytes, async () => {
    if (!LINK_QUEUE_V3_PRODUCER_ENABLED) {
      return publisher.lpush(LINK_JOB_QUEUE, JSON.stringify({
        type: 'observe',
        packet_hash: packetHash,
        rx_node_id: rxNodeId,
        src_node_id: srcNodeId,
        path_hashes: pathHashes,
        hop_count: hopCount,
        path_hash_size_bytes: pathHashSizeBytes,
      })).then(() => ({ status: 'accepted', jobId: `legacy:${packetHash}:${rxNodeId}` }));
    }
    const identity = linkObservationIdentity(packetHash, rxNodeId, generation);
    const logicalIdentity = linkObservationIdentity(packetHash, rxNodeId);
    return admitLinkV3Job(publisher, {
      version: 3,
      type: 'observe',
      job_id: identity.jobId,
      dedupe_key: identity.dedupeKey,
      logical_job_id: logicalIdentity.jobId,
      packet_hash: packetHash,
      rx_node_id: rxNodeId,
      src_node_id: srcNodeId,
      path_hashes: pathHashes,
      hop_count: hopCount,
      path_hash_size_bytes: pathHashSizeBytes,
      ...(generation ? { generation } : {}),
    });
  });
}

/** Push a physical pair evaluation job for two positioned repeater nodes. */
export function queuePhysicalLinkJob(
  nodeAId: string,
  nodeBId: string,
  generation?: string,
): Promise<LinkQueueAdmission | null> {
  if (admissionClosed) return Promise.resolve({ status: 'worker_unavailable', jobId: null });
  if (!nodeAId || !nodeBId || nodeAId === nodeBId) return Promise.resolve(null);
  const publisher = getPublisher();
  return boundedAdmission(publisher, Buffer.byteLength(JSON.stringify([nodeAId, nodeBId, generation])), async () => {
    const identity = linkPhysicalIdentity(nodeAId, nodeBId, generation);
    if (!LINK_QUEUE_V3_PRODUCER_ENABLED) {
      return publisher.lpush(LINK_JOB_QUEUE, JSON.stringify({
        type: 'physical_pair',
        node_a_id: identity.nodeAId,
        node_b_id: identity.nodeBId,
      })).then(() => ({ status: 'accepted', jobId: `legacy:${identity.nodeAId}:${identity.nodeBId}` }));
    }
    return admitLinkV3Job(publisher, {
      version: 3,
      type: 'physical_pair',
      job_id: identity.jobId,
      dedupe_key: identity.dedupeKey,
      node_a_id: identity.nodeAId,
      node_b_id: identity.nodeBId,
      ...(generation ? { generation } : {}),
    });
  });
}
