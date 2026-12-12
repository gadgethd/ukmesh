import { Router, type Request, type Response } from 'express';
import { rateLimit } from 'express-rate-limit';
import { publicJson } from '../http/publicJson.js';
import { createHopReachWorkspaceReader, HOPREACH_REPEATER_KEY, REPLAY_HASH } from '../rf/hopreachWorkspace.js';
import { pruneExpiredHopReachPlans } from '../rf/hopreachPlans.js';
import type { RfQuery } from '../rf/visibility.js';

export function createHopReachPublicRoutes(options: {
  query: RfQuery;
  network: 'ukmesh' | 'test';
  readGeneration: () => Promise<number>;
  planDirectory: string;
}) {
  const router = Router();
  router.use((_req, res, next) => {
    res.set({ 'Cache-Control': 'no-store', 'CDN-Cache-Control': 'no-store' });
    next();
  });
  const reader = createHopReachWorkspaceReader(options.query, options.network);
  const replayLimiter = rateLimit({ windowMs: 60_000, limit: 18, standardHeaders: 'draft-7', legacyHeaders: false });
  const reachLimiter = rateLimit({ windowMs: 60_000, limit: 60, standardHeaders: 'draft-7', legacyHeaders: false });
  router.use('/plans', (_req, res) => { res.sendStatus(410); });

  const deliver = (res: Response, load: (generation: number) => Promise<unknown>) => publicJson(
    res, options.readGeneration, async generation => {
      const value = await load(generation);
      return value ?? (res.status(404), { error: 'HopReach result not found' });
    }, 'no-store',
  ).catch(() => {
    res.status(503).set('CDN-Cache-Control', 'no-store').json({ error: 'HopReach data is temporarily unavailable' });
  });

  router.get('/repeaters', (_req, res) => deliver(res, reader.repeaters));
  router.get('/nodes', (_req, res) => deliver(res, async generation => ({
    nodes: Array.from((await reader.nodes(generation)).values(), node => ({ ...node, role: 'repeater' })),
  })));
  router.get('/links', replayLimiter, (_req, res) => deliver(res, reader.graph));
  router.get('/scope-stats', (_req, res) => deliver(res, async generation => {
    const scopes = await reader.scopes(generation);
    return { byRegion: Array.from(new Set(Array.from(scopes.values()).flat())).sort().map(name => ({ name })) };
  }));
  router.get('/nodes/:key/reach', reachLimiter, (req, res) => {
    const key = String(req.params['key'] ?? '').toLowerCase();
    const days = Number(req.query['days'] ?? 7);
    if (!HOPREACH_REPEATER_KEY.test(key) || !Number.isInteger(days) || days < 1 || days > 30) {
      res.status(400).json({ error: 'Invalid repeater or observation window' });
      return;
    }
    return deliver(res, generation => reader.reach(key, days, generation));
  });

  const replay = (req: Request, res: Response, detail: boolean) => {
    const hash = String(req.params['hash'] ?? '').toLowerCase();
    const seconds = detail ? 30 : Number(req.query['seconds'] ?? 30);
    if (!REPLAY_HASH.test(hash) || !Number.isInteger(seconds) || seconds < 1 || seconds > 120) {
      res.status(400).json({ error: 'Invalid packet or replay window' });
      return;
    }
    return deliver(res, generation => reader.replay(hash, seconds, generation, detail));
  };
  router.get('/packets/:hash', replayLimiter, (req, res) => replay(req, res, true));
  router.get('/replay/:hash', replayLimiter, (req, res) => replay(req, res, false));

  const prune = setInterval(() => void pruneExpiredHopReachPlans(options.planDirectory).catch(() => {
    console.warn('[hopreach] plan expiry cleanup unavailable');
  }), 60 * 60_000);
  prune.unref();
  return { router, close: () => clearInterval(prune) };
}
