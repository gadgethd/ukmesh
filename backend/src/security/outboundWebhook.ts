import { promises as dns } from 'node:dns';
import https from 'node:https';
import { BlockList, isIP } from 'node:net';
import { webhookDeliveriesTotal } from '../metrics/owner.js';

const MAX_URL_LENGTH = 2_048;
const MAX_RESPONSE_BYTES = 64 * 1_024;
const DELIVERY_TIMEOUT_MS = 8_000;
const MAX_CONCURRENCY = Math.max(
  1,
  Math.min(16, Number(process.env['OWNER_WEBHOOK_MAX_CONCURRENCY'] ?? 4) || 4),
);

const blocked = new BlockList();
for (const [network, prefix] of [
  ['0.0.0.0', 8], ['10.0.0.0', 8], ['100.64.0.0', 10], ['127.0.0.0', 8],
  ['169.254.0.0', 16], ['172.16.0.0', 12], ['192.0.0.0', 24],
  ['192.0.2.0', 24], ['192.168.0.0', 16], ['198.18.0.0', 15],
  ['198.51.100.0', 24], ['203.0.113.0', 24], ['224.0.0.0', 4],
  ['240.0.0.0', 4],
] as const) {
  blocked.addSubnet(network, prefix, 'ipv4');
}
for (const [network, prefix] of [
  ['::', 128], ['::1', 128], ['fc00::', 7], ['fe80::', 10],
  ['ff00::', 8], ['2001:db8::', 32], ['2001:10::', 28],
] as const) {
  blocked.addSubnet(network, prefix, 'ipv6');
}

export interface WebhookDnsResolver {
  resolve4(hostname: string): Promise<string[]>;
  resolve6(hostname: string): Promise<string[]>;
}

export interface ResolvedWebhookTarget {
  url: URL;
  addresses: Array<{ address: string; family: 4 | 6 }>;
}

function normalizeHostname(hostname: string): string {
  return hostname.startsWith('[') && hostname.endsWith(']')
    ? hostname.slice(1, -1)
    : hostname;
}

function parseIpv6Groups(value: string): number[] | null {
  if (!value) return [];
  const groups: number[] = [];
  for (const group of value.split(':')) {
    if (!/^[0-9a-f]{1,4}$/.test(group)) return null;
    groups.push(parseInt(group, 16));
  }
  return groups;
}

function ipv6Bytes(address: string): number[] | null {
  let text = address.toLowerCase();
  const zone = text.indexOf('%');
  if (zone >= 0) text = text.slice(0, zone);
  if (text.includes('.')) {
    const lastColon = text.lastIndexOf(':');
    const parts = text.slice(lastColon + 1).split('.').map(Number);
    if (parts.length !== 4 || parts.some((part) => !Number.isInteger(part) || part < 0 || part > 255)) return null;
    text = `${text.slice(0, lastColon + 1)}${((parts[0]! << 8) | parts[1]!).toString(16)}:${((parts[2]! << 8) | parts[3]!).toString(16)}`;
  }
  const halves = text.split('::');
  if (halves.length > 2) return null;
  const head = parseIpv6Groups(halves[0] ?? '');
  if (!head) return null;
  let groups: number[];
  if (halves.length === 1) {
    groups = head;
  } else {
    const tail = parseIpv6Groups(halves[1] ?? '');
    if (!tail || head.length + tail.length > 7) return null;
    groups = [...head, ...Array(8 - head.length - tail.length).fill(0), ...tail];
  }
  if (groups.length !== 8) return null;
  const bytes: number[] = [];
  for (const group of groups) bytes.push((group >> 8) & 0xff, group & 0xff);
  return bytes;
}

export function isPublicWebhookAddress(address: string): boolean {
  const normalized = normalizeHostname(address).toLowerCase();
  const family = isIP(normalized);
  if (family === 0) return false;
  // IPv4-mapped IPv6 forms are intentionally rejected instead of normalized;
  // this removes ambiguity between URL, DNS, and socket parsers.
  if (family === 4) return !blocked.check(normalized, 'ipv4');
  if (normalized.startsWith('::ffff:')) return false;
  const bytes = ipv6Bytes(normalized);
  if (!bytes) return false;
  // RFC 8215 local-use NAT64 prefix carries no global meaning.
  if (bytes[0] === 0x00 && bytes[1] === 0x64 && bytes[2] === 0xff && bytes[3] === 0x9b
    && bytes[4] === 0x00 && bytes[5] === 0x01) return false;
  // 64:ff9b::/96 (NAT64 well-known prefix) embeds an IPv4 address in the
  // trailing 32 bits: judge the embedded IPv4 rather than the wrapper.
  if (bytes[0] === 0x00 && bytes[1] === 0x64 && bytes[2] === 0xff && bytes[3] === 0x9b
    && bytes.slice(4, 12).every((byte) => byte === 0)) {
    return !blocked.check(bytes.slice(12).join('.'), 'ipv4');
  }
  // 2002::/16 (6to4) embeds the IPv4 address in bits 16..47.
  if (bytes[0] === 0x20 && bytes[1] === 0x02) {
    return !blocked.check(bytes.slice(2, 6).join('.'), 'ipv4');
  }
  // Deprecated IPv4-compatible (::/96) and Teredo (2001::/32) forms.
  if (bytes.slice(0, 12).every((byte) => byte === 0)) return false;
  if (bytes[0] === 0x20 && bytes[1] === 0x01 && bytes[2] === 0x00 && bytes[3] === 0x00) return false;
  return !blocked.check(normalized, 'ipv6');
}

async function resolveFamily(
  resolver: WebhookDnsResolver,
  family: 4 | 6,
  hostname: string,
): Promise<Array<{ address: string; family: 4 | 6 }>> {
  try {
    const answers = family === 4
      ? await resolver.resolve4(hostname)
      : await resolver.resolve6(hostname);
    return answers.map((address) => ({ address, family }));
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (['ENODATA', 'ENOTFOUND', 'EAI_AGAIN'].includes(String(code))) return [];
    throw error;
  }
}

export async function resolveWebhookTarget(
  rawUrl: string,
  resolver: WebhookDnsResolver = dns,
): Promise<ResolvedWebhookTarget> {
  const input = rawUrl.trim();
  if (!input || input.length > MAX_URL_LENGTH) throw new Error('WEBHOOK_URL_INVALID_LENGTH');

  let url: URL;
  try {
    url = new URL(input);
  } catch {
    throw new Error('WEBHOOK_URL_INVALID');
  }
  if (url.protocol !== 'https:') throw new Error('WEBHOOK_HTTPS_REQUIRED');
  if (url.username || url.password) throw new Error('WEBHOOK_CREDENTIALS_FORBIDDEN');
  if (url.hash) throw new Error('WEBHOOK_FRAGMENT_FORBIDDEN');
  if (url.port && url.port !== '443') throw new Error('WEBHOOK_PORT_FORBIDDEN');

  const hostname = normalizeHostname(url.hostname);
  const literalFamily = isIP(hostname);
  const addresses = literalFamily
    ? [{ address: hostname, family: literalFamily as 4 | 6 }]
    : (await Promise.all([
      resolveFamily(resolver, 4, hostname),
      resolveFamily(resolver, 6, hostname),
    ])).flat();
  if (addresses.length < 1) throw new Error('WEBHOOK_DNS_EMPTY');
  if (addresses.some(({ address }) => !isPublicWebhookAddress(address))) {
    throw new Error('WEBHOOK_ADDRESS_FORBIDDEN');
  }
  return { url, addresses };
}

let activeDeliveries = 0;
const deliveryWaiters: Array<() => void> = [];

async function acquireDeliverySlot(): Promise<() => void> {
  if (activeDeliveries >= MAX_CONCURRENCY) {
    await new Promise<void>((resolve) => deliveryWaiters.push(resolve));
  }
  activeDeliveries += 1;
  return () => {
    activeDeliveries -= 1;
    deliveryWaiters.shift()?.();
  };
}

export function webhookLookup(selected: { address: string; family: 4 | 6 }) {
  return (
    _hostname: string,
    options: { all?: boolean },
    callback: (
      error: Error | null,
      address: string | Array<{ address: string; family: number }>,
      family?: number,
    ) => void,
  ): void => {
    // Node's autoSelectFamily (default on modern releases) requests every
    // resolved address with `all: true`. Answering that call with a scalar
    // address throws ERR_INVALID_IP_ADDRESS and kills the delivery.
    if (options.all) {
      callback(null, [{ address: selected.address, family: selected.family }]);
      return;
    }
    callback(null, selected.address, selected.family);
  };
}

export async function deliverWebhook(
  rawUrl: string,
  payload: unknown,
): Promise<{ status: number; destinationHost: string }> {
  const release = await acquireDeliverySlot();
  try {
    // Resolve immediately before every attempt. The socket lookup is then
    // pinned to that validated answer while TLS still verifies the URL host.
    const target = await resolveWebhookTarget(rawUrl);
    const selected = target.addresses[0]!;
    const body = Buffer.from(JSON.stringify(payload), 'utf8');
    const status = await new Promise<number>((resolve, reject) => {
      const request = https.request(target.url, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'content-length': String(body.byteLength),
        },
        servername: isIP(normalizeHostname(target.url.hostname))
          ? undefined
          : normalizeHostname(target.url.hostname),
        lookup: webhookLookup(selected),
        timeout: DELIVERY_TIMEOUT_MS,
      }, (response) => {
        let received = 0;
        response.on('data', (chunk: Buffer) => {
          received += chunk.byteLength;
          if (received > MAX_RESPONSE_BYTES) {
            response.destroy(new Error('WEBHOOK_RESPONSE_TOO_LARGE'));
          }
        });
        response.on('error', reject);
        response.on('end', () => {
          const code = response.statusCode ?? 0;
          if (code < 200 || code >= 300) {
            reject(new Error(`WEBHOOK_HTTP_${code}`));
            return;
          }
          resolve(code);
        });
      });
      request.on('timeout', () => request.destroy(new Error('WEBHOOK_TIMEOUT')));
      request.on('error', reject);
      request.end(body);
    });
    webhookDeliveriesTotal.inc({ outcome: 'success' });
    return { status, destinationHost: target.url.hostname.toLowerCase() };
  } catch (error) {
    webhookDeliveriesTotal.inc({ outcome: 'failure' });
    throw error;
  } finally {
    release();
  }
}
