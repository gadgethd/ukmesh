// Offline operator check for ONE supplied public hashtag. Read raw group
// packets on stdin. Never register the channel, write to DB or print names.
import { createHash } from 'node:crypto';
import { createInterface } from 'node:readline';
import { MeshCoreDecoder, type GroupTextPayload } from '@michaelhart/meshcore-decoder';
import { decodePacketCompat } from '../mqtt/decodePacket.js';
import { sanitizeVerifiedSample } from '../spam/publicChannelVerify.js';

const hashtag = process.argv[2];
if (!hashtag || !/^#[^#\s]{1,48}$/u.test(hashtag)) {
  throw new Error("Usage: checkSpamChannel '#public-hashtag' [--samples] < packets.txt");
}
const keyStore = MeshCoreDecoder.createKeyStore({
  channelSecrets: [createHash('sha256').update(hashtag).digest('hex').slice(0, 32)],
});
const seen = new Set<string>();
const names = new Set<string>();
const messages = new Map<string, number>();
let scanned = 0;
for await (const line of createInterface({ input: process.stdin })) {
  if (++scanned > 5000) throw new Error('Limit input to 5000 packet lines');
  if (!/^[a-f0-9]{4,600}$/i.test(line)) continue;
  const { decoded, metadataValid, canonicalPacketId } = decodePacketCompat(line, keyStore);
  if (!metadataValid || decoded?.payloadType !== 5 || !canonicalPacketId || seen.has(canonicalPacketId)) continue;
  const body = (decoded.payload.decoded as GroupTextPayload)?.decrypted;
  if (!body?.message || body.sender?.includes('🚫')) continue;
  seen.add(canonicalPacketId);
  names.add(body.sender ?? '');
  messages.set(body.message, (messages.get(body.message) ?? 0) + 1);
}
const repeated = [...messages].filter(([, n]) => n >= 3).sort((a, b) => b[1] - a[1]);
console.log(JSON.stringify({
  scanned, matched: seen.size, distinctNames: names.size, distinctTexts: messages.size,
  repeatedTransmissions: repeated.reduce((total, [, count]) => total + count, 0),
  samples: process.argv.includes('--samples') && process.stdout.isTTY
    ? repeated.slice(0, 5).map(([text, count]) => ({ count, text: sanitizeVerifiedSample(text) }))
    : undefined,
}));
