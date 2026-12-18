import { createHmac, createSecretKey } from 'node:crypto';
import { createRequire } from 'node:module';
import { calcRegionKey, hexToBytes } from '@michaelhart/meshcore-decoder';

type TransportCode = (message: Buffer) => number;
type RegionMac = (key: Buffer) => TransportCode;

// Production images build the Node-API binding. Source checkouts can use the
// same OpenSSL HMAC through Node's standard library without a C toolchain.
const require = createRequire(import.meta.url);
let createRegionMac: RegionMac;
try {
  createRegionMac = require('./regionMac.node') as RegionMac;
} catch (error) {
  if ((error as NodeJS.ErrnoException).code !== 'MODULE_NOT_FOUND') throw error;
  createRegionMac = key => {
    const secret = createSecretKey(key);
    return message => {
      const digest = createHmac('sha256', secret).update(message).digest('latin1');
      return digest.charCodeAt(0) | (digest.charCodeAt(1) << 8);
    };
  };
}

/**
 * First transport code (uint16, little-endian) from a 4-byte transport-codes
 * hex string, as extracted from a route-type 0/3 packet. Returns null when the
 * hex is too short or malformed.
 */
export function transportCode0Of(transportCodesHex: string): number | null {
  const hex = transportCodesHex.trim();
  if (!/^(?:[0-9A-Fa-f]{4}){1,2}$/.test(hex)) return null;
  const low = Number.parseInt(hex.slice(0, 2), 16);
  const high = Number.parseInt(hex.slice(2, 4), 16);
  return low | (high << 8);
}

/**
 * Attribute a decoded scoped packet (route 0/3, transport codes present) to one
 * of the candidate public region names, or null when no candidate matches.
 *
 * The match is `HMAC-SHA256(SHA256("#name")[0:16], payloadType || payload)`
 * truncated to a little-endian uint16, compared against the packet's first
 * transport code — the same derivation the firmware uses when flooding within
 * a region (see @michaelhart/meshcore-decoder
 * region-transport, which mirrors TransportKeyStore::getAutoKeyFor()).
 */
export function decodeRegionForPacket(
  probeNames: readonly string[],
  payloadType: number | null | undefined,
  payloadRawHex: string | null | undefined,
  transportCode0: number | null,
): string | null {
  if (transportCode0 == null || payloadType == null || !payloadRawHex) return null;
  return createRegionProbe(probeNames)(payloadType, payloadRawHex, transportCode0);
}

/** A rebuild has fixed names. Reuse each reached key and parse each payload
 * once; native HMAC avoids repeated CryptoJS byte/hex/word conversions. Derive
 * keys lazily to preserve first-match and malformed-input error ordering. */
export function createRegionProbe(probeNames: readonly string[], match: 'first' | 'unique' = 'first'): (
  payloadType: number | null | undefined,
  payloadRawHex: string | null | undefined,
  transportCode0: number | null,
) => string | null {
  const probes: Array<{ name: string; code?: TransportCode }> = probeNames.map(name => ({ name }));
  return (payloadType, payloadRawHex, transportCode0) => {
    if (transportCode0 == null || payloadType == null || !payloadRawHex || probes.length === 0) return null;
    const payload = hexToBytes(payloadRawHex);
    const message = Buffer.allocUnsafe(1 + payload.length);
    message[0] = payloadType & 0xff;
    message.set(payload, 1);
    let candidate: string | null = null;
    for (const probe of probes) {
      const transportCode = probe.code ??= createRegionMac(Buffer.from(calcRegionKey(probe.name)));
      let code = transportCode(message);
      // Firmware reserves both values; apply the same nudges as the decoder.
      if (code === 0) code = 1;
      else if (code === 0xffff) code = 0xfffe;
      if (code !== (transportCode0 & 0xffff)) continue;
      if (match === 'first') return probe.name;
      // A transport code has only 16 bits. A second public name with the
      // same code is ambiguous, even if the first name looks more local.
      if (candidate !== null && candidate !== probe.name) return null;
      candidate = probe.name;
    }
    return candidate;
  };
}

/** Snapshot labels are case sensitive, public and independent of list order.
 * Keep the low-level decoder's upstream first-match semantics separate. */
export function publicRegionProbe(names: readonly string[]) {
  const canonical = new Set(names.map(name => name.trim().replace(/^#/, ''))
    .filter(name => /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(name)));
  return createRegionProbe([...canonical], 'unique');
}
