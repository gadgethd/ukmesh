import type { Request, Response, Router } from 'express';
import { rateLimit } from 'express-rate-limit';
import { readCookie } from '../../security/operatorAuth.js';
import { enrollmentPassword } from '../../owner/enrollmentProof.js';
import { getNodeIdsForUserInAcl, readAclFile } from '../../mqtt/aclManager.js';
import { validAppliedOwnerAclArtifact } from '../../owner/ownerAclArtifact.js';
import { isOwnerAclGenerationSettled } from '../../owner/ownerInventoryReadiness.js';
import type { OwnerSession } from '../../owner/ownerSession.js';

type EnrollmentPorts = {
  getOwnerSession: (req: Request) => OwnerSession | null;
  requireOwnerSession: (req: Request, res: Response) => Promise<string[] | null>;
  isSecureRequest: (req: Request) => boolean;
  verifyMqttCredentials: (username: string, password: string) => Promise<boolean>;
  clearOwnerCache?: (username: string) => void;
  reconcileOwnerAuthorization?: () => Promise<void>;
  query: (sql: string, params: unknown[]) => Promise<{rows: unknown[]}>;
};

const invalidUsername = (res: Response) => { res.status(422).json({ error: 'Invalid username.' }); };
const cookie = '__Host-ukmesh-enroll';
export function registerMqttEnrollment(router: Router, ports: EnrollmentPorts) {
  const origin = process.env['MQTT_ENROLLMENT_ORIGIN'] ?? '';
  const enabled = process.env['MQTT_SELF_ENROLLMENT'] === 'true' && URL.canParse(origin)
    && new URL(origin).protocol === 'https:' && new URL(origin).origin === origin && (process.env['OWNER_ACL_MODE'] ?? 'apply') === 'apply';
  router.get('/mqtt-enrollment/options', async (req, res) => {
    res.set('Cache-Control', 'no-store');
    const owner = enabled ? ports.getOwnerSession(req) : null;
    if (owner && !await ports.requireOwnerSession(req, res)) return;
    res.json({ enabled, existingOwner: Boolean(owner), ...(owner && { ownerUsername: owner.mqttUsername }) });
  });

  let busy = false;
  const timer = enabled ? setInterval(async () => {
    if (busy) return;
    busy = true;
    try { const { installQueuedCredential } = await import('../../owner/enrollmentStore.js');
      if (await installQueuedCredential()) await ports.reconcileOwnerAuthorization?.(); }
    catch { console.warn('[mqtt-enrollment] provisioning pending'); }
    finally { busy = false; }
  }, 5000) : undefined;
  timer?.unref();
  router.use('/mqtt-enrollment', (req, res, next) => {
    res.set('Cache-Control', 'no-store');
    if (!enabled) { res.sendStatus(404); return; }
    if (!ports.isSecureRequest(req) || req.get('origin') !== origin || !req.is('application/json')) {
      res.sendStatus(403); return;
    }
    const expectedOwner = req.body?.expectedOwner;
    if (expectedOwner !== undefined && expectedOwner !== (ports.getOwnerSession(req)?.mqttUsername ?? null)) {
      res.sendStatus(401); return;
    }
    next();
  });
  const limit = (max: number) => rateLimit({ windowMs: 60_000, limit: max, standardHeaders: 'draft-7', legacyHeaders: false });
  router.post('/mqtt-enrollment/start', limit(6), async (req, res) => {
    const key = req.body?.publicKey;
    if (typeof key !== 'string' || !/^[a-f0-9]{64}$/i.test(key)) { res.sendStatus(400); return; }
    const owner = ports.getOwnerSession(req);
    if (owner && !await ports.requireOwnerSession(req, res)) return;
    const { startEnrollment, checkUsername, InvalidEnrollmentUsername } = await import('../../owner/enrollmentStore.js');
    const handle = req.body?.handle;
    if (handle !== undefined && (owner || typeof handle !== 'string' || !/^[a-z][a-z0-9-]{0,23}$/.test(handle))) {
      invalidUsername(res); return;
    }
    if (!owner && handle !== undefined) {
      try { await checkUsername(handle); }
      catch (error) {
        if (error instanceof InvalidEnrollmentUsername) { invalidUsername(res); return; }
        throw error;
      }
    }
    let challenge;
    try { challenge = await startEnrollment(origin, key.toUpperCase(), owner?.mqttUsername ?? null, handle); }
    catch (error) {
      if (error instanceof InvalidEnrollmentUsername) { invalidUsername(res); return; }
      throw error;
    }
    if (!challenge) { res.sendStatus(429); return; }
    res.cookie(cookie, challenge.session, { secure: true, httpOnly: true, sameSite: 'strict', path: '/', maxAge: 40*60_000 });
    res.json({ digest: challenge.digest, expires: challenge.expires });
  });
  router.post('/mqtt-enrollment/prove', limit(12), async (req, res) => {
    const signature = req.body?.signature;
    const session = readCookie(req.headers.cookie, cookie);
    if (!session || typeof signature !== 'string') { res.sendStatus(400); return; }
    const owner = ports.getOwnerSession(req);
    if (owner && !await ports.requireOwnerSession(req, res)) return;
    const { confirmEnrollment, EnrollmentCapacityError, getEnrollment, InvalidEnrollmentUsername } = await import('../../owner/enrollmentStore.js');
    try {
      if (!await confirmEnrollment(session, signature, owner?.mqttUsername ?? null)) { res.sendStatus(409); return; }
    } catch (error) {
      if (error instanceof InvalidEnrollmentUsername) { invalidUsername(res); return; }
      if (error instanceof EnrollmentCapacityError) { res.sendStatus(429); return; }
      throw error;
    }
    if (owner && (await getEnrollment(session))?.additional) {
      ports.clearOwnerCache?.(owner.mqttUsername);
      await ports.reconcileOwnerAuthorization?.();
    }
    res.json({ state: 'configuring' });
  });
  router.post('/mqtt-enrollment/status', limit(40), async (req, res) => {
    const session = readCookie(req.headers.cookie, cookie);
    const { getEnrollment, deliverEnrollment, checkUsername, InvalidEnrollmentUsername } = await import('../../owner/enrollmentStore.js');
    const { getAppliedOwnerAclArtifact, getOwnerAclReadiness, getOwnerNodeIdsForUsername } = await import('../../owner/ownerAuth.js');
    const row = session && await getEnrollment(session);
    if (!row) { res.sendStatus(410); return; }
    const expectedOwner = req.body?.expectedOwner;
    if (expectedOwner !== undefined && expectedOwner !== (row.additional ? row.mqtt_username : null)) {
      res.sendStatus(409); return;
    }
    const publicKey = req.body?.publicKey;
    if (publicKey !== undefined && (typeof publicKey !== 'string' || publicKey.toUpperCase() !== row.node_id)) {
      res.sendStatus(409); return;
    }
    const device = publicKey === undefined ? {} : { publicKey: row.node_id };
    if (row.additional) {
      if (!await ports.requireOwnerSession(req, res)) return;
      if (ports.getOwnerSession(req)?.mqttUsername !== row.mqtt_username) { res.sendStatus(403); return; }
    }
    if (row.state === 'challenge') {
      if (!row.additional && /^[a-z][a-z0-9-]{0,23}$/.test(row.mqtt_username)) {
        try { await checkUsername(row.mqtt_username); }
        catch (error) {
          if (error instanceof InvalidEnrollmentUsername) { invalidUsername(res); return; }
          throw error;
        }
      }
      res.json({ ...device, state: 'challenge', digest: row.digest }); return;
    }
    if (row.state === 'queued') { res.json({ ...device, state: 'configuring' }); return; }
    if (!(await getOwnerNodeIdsForUsername(row.mqtt_username, 'password')).includes(row.node_id)) { res.sendStatus(409); return; }
    if (row.state === 'delivered') {
      const packet = await ports.query('SELECT 1 FROM mesh.packets WHERE rx_node_id=$1 AND time >= $2 LIMIT 1', [row.node_id, row.issued_at]);
      res.json({ ...device, state: packet.rows.length ? 'receiving' : 'waiting', username: row.mqtt_username }); return;
    }
    const state = await getOwnerAclReadiness();
    const generation = state.appliedGeneration;
    const artifact = generation && isOwnerAclGenerationSettled(state) && await getAppliedOwnerAclArtifact(generation);
    if (!artifact || !validAppliedOwnerAclArtifact(artifact, generation!) || artifact.content !== readAclFile()
      || !getNodeIdsForUserInAcl(artifact.content, row.mqtt_username).includes(row.node_id)) {
      res.json({ ...device, state: 'configuring' }); return;
    }
    if (!row.additional && !row.delivery_salt) { res.sendStatus(410); return; }
    const password = row.delivery_salt ? enrollmentPassword(session, row.delivery_salt) : undefined;
    if (password && !await ports.verifyMqttCredentials(row.mqtt_username, password)) { res.json({ ...device, state: 'configuring' }); return; }
    if (req.body?.claim !== true) { res.json({ ...device, state: 'available' }); return; }
    if (!await deliverEnrollment(row.id)) { res.sendStatus(409); return; }
    res.json({ ...device, state: 'ready', username: row.mqtt_username, password });
  });
  return () => clearInterval(timer);
}
