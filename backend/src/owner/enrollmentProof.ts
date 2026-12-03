import { createHash, createHmac, randomBytes, randomUUID } from 'node:crypto';
import { Point, verifyAsync } from '@noble/ed25519';

const sha256 = (s: string) => createHash('sha256').update(s).digest('hex');
export const enrollmentSessionHash = (session: string) => sha256('session:' + session);
// Independent of the stored session hash. Only the enrolling browser retains the random secret.
export function enrollmentPassword(session: string, deliverySalt: string) {
  const password = createHmac('sha256', Buffer.from(session, 'hex')).update('mqtt-enrollment-password:' + deliverySalt).digest('base64url');
  // Pending grants from older releases must still yield their installed password.
  return deliverySalt.startsWith('v2:') ? password.slice(0, 24) : password;
}

export function newEnrollment(origin: string, key: string, owner: string | null, handle?: string) {
  const id = randomUUID();
  const session = randomBytes(32).toString('hex');
  const expires = Date.now() + 600_000;
  const username = owner ?? (handle ? 'obs.' + handle : 'obs-' + randomBytes(12).toString('hex'));
  const digest = sha256(JSON.stringify([origin, id, key, username, expires, randomBytes(32).toString('hex')]));
  return { id, session, expires, username, digest };
}

export async function verifyEnrollmentSignature(key: string, digest: string, signature: string) {
  if (!/^[0-9a-f]{64}$/i.test(key) || !/^[0-9a-f]{64}$/.test(digest) || !/^[0-9a-f]{128}$/i.test(signature)) return false;
  try {
    const point = Point.fromHex(key, false);
    if (point.isSmallOrder() || !point.isTorsionFree()) return false;
    return await verifyAsync(signature, Buffer.from('UKMesh MQTT enrollment v1:' + digest), key, { zip215: false });
  } catch {
    return false;
  }
}
