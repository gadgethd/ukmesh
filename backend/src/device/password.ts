import { argon2, randomBytes, timingSafeEqual } from 'node:crypto';

const format = '$argon2id$v=19$m=19456,t=2,p=1$';
let running = 0;
async function derive(password: string, salt: Buffer): Promise<Buffer> {
  // Bound native memory separately from per-user and per-IP HTTP throttles.
  if (running >= 4) throw new Error('PORTAL_BUSY');
  running++;
  try {
    return await new Promise<Buffer>((resolve, reject) => argon2('argon2id', {
      message: Buffer.from(password), nonce: salt, memory: 19456, passes: 2, parallelism: 1, tagLength: 32,
    }, (err, key) => err ? reject(err) : resolve(key)));
  } finally { running--; }
}

export async function newPortalPassword() {
  const password = randomBytes(18).toString('base64url');
  const salt = randomBytes(16);
  const hash = await derive(password, salt);
  return { password, verifier: format + salt.toString('base64url') + '$' + hash.toString('base64url') };
}

export async function verifyPortalPassword(password: string, stored: string | null): Promise<boolean> {
  if (!stored?.startsWith(format)) return false;
  const parts = stored.slice(format.length).split('$');
  if (parts.length !== 2 || !/^[\w-]{22}$/.test(parts[0]!) || !/^[\w-]{43}$/.test(parts[1]!)) return false;
  const actual = await derive(password, Buffer.from(parts[0]!, 'base64url'));
  return timingSafeEqual(actual, Buffer.from(parts[1]!, 'base64url'));
}

export async function verifyOwnerLogin(username: string, password: string, legacy: (user: string, password: string) => Promise<boolean>) {
  const { withEnrollmentTransaction } = await import('../owner/ownerAuth.js');
  const account = await withEnrollmentTransaction(async client =>
    (await client.query('SELECT login_method,portal_verifier,is_active FROM core.owner_accounts WHERE mqtt_username=$1', [username])).rows[0]);
  if (account && !account.is_active) return false;
  if (!account || account.login_method === 'mqtt') return legacy(username, password);
  if (account.login_method !== 'argon2id') return false;
  return verifyPortalPassword(password, account.portal_verifier);
}
