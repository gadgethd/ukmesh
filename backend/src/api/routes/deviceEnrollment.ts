import type { Request, RequestHandler, Response, Router } from 'express';
import { rateLimit } from 'express-rate-limit';
import type { OwnerSession } from '../../owner/ownerSession.js';
import { deviceConfig, DeviceError, iatas, origin } from '../../device/config.js';
import { outcomes } from '../../device/metrics.js';
import { readCookie, verifyDoubleSubmitCsrf } from '../../security/operatorAuth.js';

type Ports = {
  getOwnerSession(req: Request): OwnerSession | null;
  requireOwnerSession(req: Request, res: Response): Promise<string[] | null>;
  isSecureRequest(req: Request): boolean;
  invalidateOwnerNodeIdCache(username: string): void;
  clearOwnerCache(username: string): void;
};
const cookie = '__Host-ukmesh-device';
const throttle = (limit: number, windowMs = 60_000) =>
  rateLimit({ limit, windowMs, legacyHeaders: false, standardHeaders: 'draft-7', message: { error: 'rate' } });
const fields = {
  availability: ['handle'], start: ['operation','publicKey','expectedOwner','iata','handle'], prove: ['id','signature','setupName'],
  credentials: ['id'], activate: ['id','publicKey','confirm','saved'], status: [],
};
function forbiddenOrigin(req: Request) {
  const supplied = req.get('origin');
  return supplied !== undefined && supplied !== origin;
}
const noStore: RequestHandler = (_req, res, next) => { res.set('Cache-Control', 'private, no-store'); next(); };

export function registerDeviceEnrollment(router: Router, ports: Ports) {
  const config = deviceConfig();
  const path = '/device-enrollment';
  router.use(path, noStore);
  router.get(path + '/options', throttle(40), async (req, res) => {
    if (!config.registration || !ports.isSecureRequest(req)) { res.json({ enabled: false }); return; }
    if (forbiddenOrigin(req)) { res.status(403).json({error:'origin'}); return; }
    const owner = ports.getOwnerSession(req);
    if (owner && !await ports.requireOwnerSession(req, res)) return;
    try {
      await (await import('../../device/store.js')).requireDeviceStore();
      const pending = owner ? undefined : await (await import('../../device/claims.js')).pendingDelivery(readCookie(req.headers.cookie, cookie) ?? undefined);
      res.json({ enabled: true, transport: config.transport, owner: owner?.mqttUsername ?? null, regions: iatas, pending,
        ...(config.temporary ? { temporary: true } : {}), migration: config.migration && !!owner });
    } catch { res.sendStatus(503); }
  });
  router.get('/owner/observers/:key/verification', noStore, throttle(120), async (req, res) => {
    if (!config.enabled) { res.sendStatus(404); return; }
    if (!ports.isSecureRequest(req) || forbiddenOrigin(req)) { res.status(403).json({error:'origin'}); return; }
    const ids = await ports.requireOwnerSession(req, res);
    if (!ids) return;
    const owner = ports.getOwnerSession(req);
    const key = String(req.params['key']).toUpperCase();
    if (!owner || !ids.includes(key)) { res.sendStatus(404); return; }
    try {
      const { ownerVerification } = await import('../../device/status.js');
      res.json(await ownerVerification(key, owner.mqttUsername));
    } catch (error) { res.sendStatus(error instanceof DeviceError ? error.status : 503); }
  });
  router.use(path, (req, res, next) => {
    if (!config.registration) { res.status(404).json({error:'unavailable'}); return; }
    if (!ports.isSecureRequest(req) || forbiddenOrigin(req)
      || (req.method !== 'GET' && (req.get('origin') !== origin || !req.is('application/json')
        || !verifyDoubleSubmitCsrf(req, 'meshcore_owner_csrf')))) { res.status(403).json({error:'origin_or_csrf'}); return; }
    next();
  });
  const handle = (action: keyof typeof fields): RequestHandler => async (req, res) => {
    try {
      const owner = ports.getOwnerSession(req);
      if (owner && !await ports.requireOwnerSession(req, res)) return;
      const { checkHandle, startClaim, proveClaim, activateClaim, deliverCredentials, pendingDelivery } = await import('../../device/claims.js');
      const body = req.body ?? {};
      const allowed: readonly string[] = fields[action];
      if (typeof body !== 'object' || Array.isArray(body) || Object.keys(body).some(name=>!allowed.includes(name))) {
        throw new DeviceError('invalid_request',400);
      }
      const binding = { session: readCookie(req.headers.cookie, cookie) ?? '', owner,
        id: action === 'status' ? req.get('x-registration-id') ?? '' : body.id };
      switch (action) {
        case 'availability':
          if (owner) throw new DeviceError('account_changed',401);
          await checkHandle(body.handle);
          res.json({available:true});
          break;
        case 'start': {
          if (body.expectedOwner !== (owner?.mqttUsername ?? null)) throw new DeviceError('account_changed', 401);
          if (await pendingDelivery(binding.session)) throw new DeviceError('delivery_pending', 409);
          const { session, ...result } = await startClaim(body, owner, config);
          res.cookie(cookie, session, { secure: true, httpOnly: true, sameSite: 'strict', path: '/', maxAge: 50 * 60_000 });
          res.json(result);
          break;
        }
        case 'prove': {
          const result = await proveClaim(binding, body.signature, config, body.setupName);
          ports.invalidateOwnerNodeIdCache(result.username);
          ports.clearOwnerCache(result.username);
          res.json(result);
          break;
        }
        case 'credentials': res.json(await deliverCredentials(binding)); break;
        case 'activate':
          if (body.confirm !== true || body.saved !== true) throw new DeviceError('confirmation', 400);
          if (typeof body.publicKey !== 'string' || !/^[0-9a-f]{64}$/i.test(body.publicKey)) throw new DeviceError('invalid_request',400);
          res.json(await activateClaim(binding, body.publicKey.toUpperCase(), config));
          break;
        case 'status': {
          const { claimStatus } = await import('../../device/status.js');
          res.json(await claimStatus(binding));
          break;
        }
      }
      outcomes.inc({ operation: action, outcome: 'ok' });
    } catch (error) {
      const problem = error instanceof DeviceError ? error : new DeviceError('unavailable', 503);
      outcomes.inc({ operation: action, outcome: problem.category });
      res.status(problem.status).json({ error: problem.category });
    }
  };
  router.post(path + '/availability', throttle(20), handle('availability'));
  router.post(path + '/start', throttle(config.starts, 3_600_000), handle('start'));
  router.post(path + '/prove', throttle(12), handle('prove'));
  router.post(path + '/credentials', throttle(6), handle('credentials'));
  router.post(path + '/activate', throttle(8), handle('activate'));
  router.get(path + '/status', throttle(40), handle('status'));
  let closed = false;
  let stop: (()=>void) | undefined;
  if (config.enabled) {
    void import('../../device/expiry.js').then(({startExpiry}) => {
      if (!closed) stop = startExpiry(username => {
        ports.invalidateOwnerNodeIdCache(username);
        ports.clearOwnerCache(username);
      }, config.dev);
    });
  }
  return () => { closed = true; stop?.(); };
}
