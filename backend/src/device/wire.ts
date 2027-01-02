import { createHash } from 'node:crypto';
import { Point, verifyAsync } from '@noble/ed25519';
import mqttPacket, { type Packet, type IConnectPacket, type IPublishPacket } from 'mqtt-packet';
import { MeshCoreDecoder } from '@michaelhart/meshcore-decoder';
import { decodePacketCompat, verifyAdvertSignature } from '../mqtt/decodePacket.js';
import { audience, DeviceError, topicRoot } from './config.js';

const header = Buffer.from('{"alg":"Ed25519","typ":"JWT"}').toString('base64url');
const keyStore = MeshCoreDecoder.createKeyStore({ channelSecrets: [] });
const decoder = new TextDecoder('utf-8', { fatal: true });
const models = new Set(['Heltec V3','Heltec V4','Heltec Wireless Stick Lite V3']);
export const maxFrame = 4096;
export const topic = (iata: string, key: string, type: 'status'|'packets') => `${topicRoot}/${iata}/${key}/${type}`;

function reject(category: string): never { throw new DeviceError(category, 403); }

// MCRS sends one complete binary MQTT 3.1.1 frame per WebSocket message.
// Require canonical lengths and flags, with no trailing or truncated packet.
export function frame(bytes: Buffer): Packet {
  if (bytes.length > maxFrame || bytes.length < 2 || ![0x10,0x30,0x31,0xc0,0xe0].includes(bytes[0]!)) reject('frame');
  if (bytes[0] === 0x10 && (bytes[2 + (bytes[1]! >> 7) + 7] !== 0xe6)) reject('connect');
  const packets: Packet[] = [];
  try {
    const parser = mqttPacket.parser({ protocolVersion: 4 });
    parser.on('packet', packet => packets.push(packet));
    parser.on('error', () => reject('frame'));
    parser.parse(bytes);
    if (packets.length !== 1 || !mqttPacket.generate(packets[0]!).equals(bytes)) reject('frame');
    return packets[0]!;
  } catch { reject('frame'); }
}

export async function verifyToken(username: string, token: string, now: number) {
  if (!Number.isSafeInteger(now) || now < 1704067200) reject('clock');
  if (!/^v1_[0-9A-F]{64}$/.test(username) || token.length > 768) reject('format');
  const key = username.slice(3);
  const [encoded, payload, signature, extra] = token.split('.');
  if (encoded !== header || !payload || !signature || extra !== undefined || !/^[0-9A-F]{128}$/.test(signature)) reject('format');
  let claims;
  try { claims = JSON.parse(decoder.decode(Buffer.from(payload, 'base64url'))); }
  catch { reject('format'); }
  if (claims?.aud !== audience) reject('audience');
  if (claims.publicKey !== key) reject('key');
  const { iat, exp } = claims;
  if (!Number.isSafeInteger(iat) || !Number.isSafeInteger(exp) || iat < 1704067200
      || iat > now+60 || exp < now-60 || exp <= iat || exp-iat > 3600) reject('time');
  const canonical = JSON.stringify({ publicKey: key, aud: audience, iat, exp });
  if (Buffer.from(canonical).toString('base64url') !== payload) reject('format');
  try {
    const point = Point.fromHex(key, false);
    if (point.isSmallOrder() || !point.isTorsionFree()
      || !await verifyAsync(signature, Buffer.from(encoded + '.' + payload), key, { zip215: false })) reject('signature');
  } catch { reject('signature'); }
  return { key, digest: createHash('sha256').update(token).digest('hex'), until: new Date((exp+61)*1000) };
}

function envelope(payload: string | Buffer, key: string) {
  if (payload.length > 2048) reject('oversize');
  let data;
  try { data = JSON.parse(typeof payload === 'string' ? payload : decoder.decode(payload)); }
  catch { reject('payload'); }
  if (data?.origin_id !== key || typeof data.origin !== 'string' || data.origin.length > 64
    || /[\x00-\x1f\x7f]/.test(data.origin)) reject('identity');
  return data;
}

const inRange = (n: unknown, min: number, max: number) => typeof n === 'number' && Number.isSafeInteger(n) && n >= min && n <= max;
function statusPayload(payload: string | Buffer, key: string, status: 'online'|'offline', now: number) {
  const data = envelope(payload, key);
  const stats = data.stats;
  if (data.status !== status || data.client_version !== 'MCRS MQTT' || typeof data.repeat !== 'boolean'
      || !models.has(data.model) || typeof data.firmware_version !== 'string'
      || !/^[a-zA-Z0-9.+ -]{1,80}$/.test(data.firmware_version)
      || typeof data.radio !== 'string' || !/^\d{1,4}(?:\.\d{1,6})?,\d{1,3}(?:\.\d{1,6})?,\d{1,2},\d{1,2}$/.test(data.radio)
      || typeof data.timestamp !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/.test(data.timestamp)
      || !Number.isFinite(Date.parse(data.timestamp)) || Math.abs(Date.parse(data.timestamp)-now) > 60_000
      || !stats || !inRange(stats.uptime_ms,0,Number.MAX_SAFE_INTEGER) || stats.uptime_secs !== Math.floor(stats.uptime_ms/1000)
      || !(stats.noise_floor === null || inRange(stats.noise_floor,-200,100))
      || !(stats.battery_mv === null || inRange(stats.battery_mv,0,65535))) reject('status');
  const { model, firmware_version, radio, client_version, timestamp, repeat, origin } = data;
  const { noise_floor,battery_mv,uptime_ms,uptime_secs } = stats;
  return { status, model, firmware_version, radio, client_version, timestamp, repeat, origin, origin_id: key,
    stats: { noise_floor,battery_mv,uptime_ms,uptime_secs } };
}

export function verifyConnect(packet: IConnectPacket, now: number) {
  if (packet.protocolId !== 'MQTT' || packet.protocolVersion !== 4 || packet.clean !== true
      || packet.keepalive !== 60 || !packet.username || !packet.password
      || !/^mcrs-[0-9a-f]{6}-[1-9]$/.test(packet.clientId)) reject('connect');
  return verifyToken(packet.username, packet.password.toString('utf8'), Math.floor(now/1000));
}
export function verifyWill(packet: IConnectPacket, key: string, iata: string, now: number) {
  const will = packet.will;
  if (!will || will.retain !== true || will.qos !== 0 || will.topic !== topic(iata,key,'status')) reject('will');
  statusPayload(will.payload, key, 'offline', now);
}

export type Accepted = { payload: Buffer; topic: string; packetId?: string; rx: boolean;
  hops?: number; historical?: boolean; cell?: [number,number] };
export async function validatePublish(packet: IPublishPacket, key: string, iata: string, now: number): Promise<Accepted> {
  if (packet.dup || packet.qos !== 0) reject('qos');
  if (packet.topic === topic(iata,key,'status') && packet.retain === true) {
    const status = statusPayload(packet.payload, key, 'online', now);
    return { payload: Buffer.from(JSON.stringify(status)), topic: packet.topic, rx: false };
  }
  if (packet.topic !== topic(iata,key,'packets') || packet.retain) reject('topic');
  const data = envelope(packet.payload, key);
  const { direction, raw, RSSI, SNR, origin } = data;
  if (data.type !== 'PACKET' || !['tx','rx'].includes(direction) || typeof raw !== 'string'
      || !/^(?:[A-F0-9]{2}){3,255}$/.test(raw) || typeof RSSI !== 'string' || !/^-?\d{1,3}$/.test(RSSI)
      || !inRange(Number(RSSI),-200,100) || typeof SNR !== 'string' || !/^-?\d{1,3}(?:\.\d{1,2})?$/.test(SNR)
      || Math.abs(Number(SNR)) > 100 || (data.timestamp !== undefined && (typeof data.timestamp !== 'string'
        || !Number.isFinite(Date.parse(data.timestamp)) || Math.abs(Date.parse(data.timestamp)-now) > 60_000))) reject('packet');
  const decoded = decodePacketCompat(raw, keyStore);
  if (!decoded.metadataValid || !decoded.canonicalPacketId || !decoded.decoded?.isValid
      || (decoded.decoded.payloadType === 4 && !await verifyAdvertSignature(decoded.decoded))) reject('wire');
  const payload = Buffer.from(JSON.stringify({ type: 'PACKET', origin, origin_id: key, direction, raw, RSSI, SNR }));
  const event: Accepted={ payload, topic:packet.topic, packetId:decoded.canonicalPacketId,
    rx:direction==='rx', hops:decoded.pathHashCount };
  if (decoded.decoded.payloadType===4) {
    const advert=decoded.decoded.payload.decoded as unknown as {
      timestamp:number; publicKey:string; appData?:{ location?: { latitude:number; longitude:number } } };
    event.historical = Math.abs(now - advert.timestamp*1000)>86_400_000;
    const location = advert.appData?.location;
    if (advert.publicKey.toUpperCase()===key && location && Number.isFinite(location.latitude) && Number.isFinite(location.longitude)) {
      event.cell=[Math.round(location.latitude),Math.round(location.longitude)];
    }
  }
  return event;
}
