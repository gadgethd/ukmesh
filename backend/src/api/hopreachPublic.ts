import express, { Router, type Request, type Response } from 'express';
import { rateLimit } from 'express-rate-limit';
import { publicJson } from '../http/publicJson.js';
import { createHopReachWorkspaceReader, HOPREACH_REPEATER_KEY, REPLAY_HASH } from '../rf/hopreachWorkspace.js';
import { createHopReachPlanStore, HOPREACH_SHARE_ID, HopReachPlanCapacityError, parseSharedHopReachPlan,
  renderSharedHopReachPlan } from '../rf/hopreachPlans.js';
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
  const plans = createHopReachPlanStore(options.planDirectory);
  const replayLimiter = rateLimit({ windowMs: 60_000, limit: 18, standardHeaders: 'draft-7', legacyHeaders: false });
  const reachLimiter = rateLimit({ windowMs: 60_000, limit: 60, standardHeaders: 'draft-7', legacyHeaders: false });
  const planLimiter = rateLimit({ windowMs: 60_000, limit: 5, standardHeaders: 'draft-7', legacyHeaders: false });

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

  router.get('/plans/:id', (req, res) => {
    if (!HOPREACH_SHARE_ID.test(req.params.id)) {
      res.status(404).set('Cache-Control', 'no-store').json({ error: 'Plan not found or expired' });
      return;
    }
    const id = req.params.id;
    res.set('X-Robots-Tag', 'noindex, nofollow');
    return deliver(res, async generation => {
      const stored = await plans.read(id);
      return stored ? renderSharedHopReachPlan(stored, await reader.nodes(generation)) : null;
    });
  });
  router.post('/plans', planLimiter, express.json({ limit: '50kb' }), async (req, res) => {
    res.set('Cache-Control', 'no-store');
    const site = req.get('Sec-Fetch-Site');
    if (site && site !== 'same-origin') {
      res.status(403).json({ error: 'Open HopReach to share a plan' });
      return;
    }
    const plan = parseSharedHopReachPlan(req.body);
    if (!plan) {
      res.status(400).json({ error: 'Invalid plan geometry' });
      return;
    }
    try {
      const generation = await options.readGeneration();
      const nodes = await reader.nodes(generation);
      if (plan.overrides.some(override => !nodes.has(override.pubkey))) {
        res.status(400).json({ error: 'A repeater in this plan is no longer available' });
        return;
      }
      if (generation !== await options.readGeneration()) throw new Error('PUBLIC_VISIBILITY_CHANGED');
      const share = await plans.save(plan);
      res.status(201).json({ ...share, url: '/hopreach?plan=' + share.id });
    } catch (error) {
      if (error instanceof HopReachPlanCapacityError) {
        res.status(429).json({ error: 'Plan sharing is at capacity. Try again later.' });
      } else {
        res.status(503).json({ error: 'Plan sharing is temporarily unavailable' });
      }
    }
  });

  const prune = setInterval(() => void plans.prune().catch(() => {
    console.warn('[hopreach] plan expiry cleanup unavailable');
  }), 60 * 60_000);
  prune.unref();
  return { router, close: () => clearInterval(prune) };
}
