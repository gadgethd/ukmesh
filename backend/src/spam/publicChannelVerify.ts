import { createHash, createHmac } from 'node:crypto';
import { MeshCoreDecoder, type GroupTextPayload } from '@michaelhart/meshcore-decoder';
import { decodePacketCompat, parseCompatPacketHeader } from '../mqtt/decodePacket.js';
import { sanitizeSample } from './sanitize.js';

// ---------------------------------------------------------------------------
// Collision-safe verification of GroupText packets against public candidates.
//
// The wire channel identifier is one byte, so hundreds or thousands of
// documented channels can share it. A packet is only attributed to a channel
// after (1) the 2-byte HMAC prefilter, (2) full decoder metadata validation and
// (3) a check that exactly one distinct channel key verifies the complete
// packet. Zero or multiple verifying keys never produce a channel name.
// ---------------------------------------------------------------------------

export interface VerifyCandidate {
  fingerprint: Uint8Array;
  secret: Uint8Array;
  name: string;
}

export type VerificationResult =
  | { status: 'match'; fingerprint: Buffer; channel: string; digest: string; sample: string; verifiedCount: 1 }
  | { status: 'excluded'; verifiedCount: 1 }
  | { status: 'ambiguous'; verifiedCount: number }
  | { status: 'none'; verifiedCount: 0; malformed: boolean }
  | { status: 'deferred' };

export interface VerifyOptions {
  /** Absolute performance.now() value after which work should be deferred. */
  deadlinePerf?: number;
  nowPerf?: () => number;
}

export function normalizeChannelHash(hash: string): number | null {
  const trimmed = hash.trim();
  if (!/^[0-9a-fA-F]{2}$/.test(trimmed)) return null;
  return parseInt(trimmed, 16);
}

/** Stable cache identity for the complete packet and its declared channel byte. */
export function packetCacheKey(hash: string, rawHex: string): Buffer {
  return createHash('sha256')
    .update('spam-public-channel-v1\0')
    .update(hash.trim().toUpperCase())
    .update('\0')
    .update(rawHex.trim().toLowerCase())
    .digest();
}

/** Channel hash byte derived the same way as MeshCore's ChannelCrypto. */
export function channelHashForSecret(secret: Uint8Array): number {
  return createHash('sha256').update(secret).digest()[0]!;
}

/**
 * Sanitise a verified message for public display. Mirrors the existing Spam
 * Watch sample rules and adds redaction for e-mail/phone/profanity before the
 * shared sanitizeSample truncation pass.
 */
export function sanitizeVerifiedSample(message: string): string {
  const safe = message.normalize('NFKC').replace(/[\p{Cc}\p{Cf}]/gu, ' ')
    .replace(/\S+@\S+\.\S+/g, '[email]')
    .replace(/\+?\d(?:[ ().-]*\d){7,}/g, '[number]')
    .replace(/\b(?:fuck\w*|shit\w*|cunt\w*)\b/gi, '[redacted]');
  return sanitizeSample(safe, false);
}

interface VerifiedCandidate {
  fingerprint: Buffer;
  name: string;
  message: string;
  sender: string;
}

export interface VerifiedCandidateData {
  fingerprint: Uint8Array;
  name: string;
  message: string;
  sender: string;
}

/**
 * Turn the set of cryptographically verified candidates into a public result.
 * More than one distinct key fingerprint is always ambiguous, even if one
 * sender carries the exclusion marker.
 */
export function classifyVerifiedCandidates(matches: VerifiedCandidateData[]): VerificationResult {
  const unique = new Map<string, VerifiedCandidateData>();
  for (const match of matches) {
    const key = Buffer.from(match.fingerprint).toString('hex');
    if (!unique.has(key)) unique.set(key, match);
  }
  if (unique.size === 0) return { status: 'none', verifiedCount: 0, malformed: false };
  if (unique.size > 1) return { status: 'ambiguous', verifiedCount: unique.size };
  const only = [...unique.values()][0]!;
  if (only.sender.includes('🚫')) return { status: 'excluded', verifiedCount: 1 };
  return {
    status: 'match',
    fingerprint: Buffer.from(only.fingerprint),
    channel: only.name,
    digest: createHash('sha256').update(only.message).digest('hex'),
    sample: sanitizeVerifiedSample(only.message),
    verifiedCount: 1,
  };
}

function verifyWithDecoder(rawHex: string, hashHex: string, secret: Uint8Array): {
  message: string;
  sender: string;
} | null {
  const secretHex = Buffer.from(secret).toString('hex');
  let decoded: ReturnType<typeof decodePacketCompat>['decoded'];
  try {
    const keyStore = MeshCoreDecoder.createKeyStore({ channelSecrets: [secretHex] });
    const result = decodePacketCompat(rawHex, keyStore);
    if (!result.metadataValid || !result.canonicalPacketId) return null;
    decoded = result.decoded;
  } catch {
    return null;
  }
  if (!decoded || decoded.payloadType !== 5) return null;
  const payload = decoded.payload.decoded as GroupTextPayload | undefined;
  if (!payload || typeof payload.channelHash !== 'string'
    || payload.channelHash.trim().toUpperCase() !== hashHex.toUpperCase()) return null;
  const body = payload.decrypted;
  if (!body?.message?.trim()) return null;
  return { message: body.message, sender: body.sender ?? '' };
}

/**
 * Verify a raw packet against a candidate set. Iterates every candidate from
 * the 1-byte hash bucket; a second distinct verifying key makes the result
 * ambiguous (undefined / no public name) rather than guessing.
 */
export function verifyPacketCandidates(
  rawHex: string,
  hashHex: string,
  candidates: Iterable<VerifyCandidate>,
  options: VerifyOptions = {},
): VerificationResult {
  const hashByte = normalizeChannelHash(hashHex);
  if (hashByte === null) return { status: 'none', verifiedCount: 0, malformed: true };

  const header = parseCompatPacketHeader(rawHex);
  if (!header || header.payloadType !== 5) {
    return { status: 'none', verifiedCount: 0, malformed: true };
  }
  const payload = header.bytes.subarray(header.payloadOffset);
  if (payload.length < 19 || payload[0] !== hashByte) {
    return { status: 'none', verifiedCount: 0, malformed: true };
  }
  const cipherMac = payload.subarray(1, 3);
  const ciphertext = payload.subarray(3);
  if (ciphertext.length < 16 || ciphertext.length % 16 !== 0) {
    return { status: 'none', verifiedCount: 0, malformed: true };
  }

  const nowPerf = options.nowPerf ?? (() => performance.now());
  const deadlinePerf = options.deadlinePerf;
  const seen = new Set<string>();
  const key32 = Buffer.alloc(32);
  let verified: VerifiedCandidate | null = null;
  let checked = 0;
  let malformed = false;

  for (const candidate of candidates) {
    if (options.deadlinePerf !== undefined && (checked & 31) === 0 && nowPerf() >= deadlinePerf!) {
      return { status: 'deferred' };
    }
    checked += 1;
    if (candidate.secret.length !== 16) continue;
    const fingerprintHex = Buffer.from(candidate.fingerprint).toString('hex');
    if (seen.has(fingerprintHex)) continue;
    seen.add(fingerprintHex);

    key32.fill(0);
    key32.set(candidate.secret, 0);
    const mac = createHmac('sha256', key32).update(ciphertext).digest();
    if (mac[0] !== cipherMac[0] || mac[1] !== cipherMac[1]) continue;

    const body = verifyWithDecoder(rawHex, hashHex, candidate.secret);
    if (!body) continue;
    const fingerprint = Buffer.from(candidate.fingerprint);
    if (verified) {
      return { status: 'ambiguous', verifiedCount: 2 };
    }
    verified = { fingerprint, name: candidate.name, message: body.message, sender: body.sender };
  }

  if (!verified) return { status: 'none', verifiedCount: 0, malformed };
  return classifyVerifiedCandidates([verified]);
}
