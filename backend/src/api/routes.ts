import type { HealthRuntime } from '../health/runtime.js';
import { Request, Router } from 'express';
import {
  CHARTS_CACHE_TTL_MS,
  CHARTS_CACHE_STALE_TTL_MS,
  INFERRED_NODES_CACHE_TTL_MS,
  NODE_LINKS_CACHE_TTL_MS,
  OWNER_DASHBOARD_CACHE_TTL_MS,
  OWNER_LIVE_CACHE_TTL_MS,
  STATS_CACHE_TTL_MS,
  createApiCaches,
} from './bootstrap/caches.js';
import { getMultibytePathSegments } from '../repositories/topologyReads.js';
import { getNodes, getNodeHistory, getNodeAdverts, getTopAdvertingRepeaters } from '../repositories/nodeReads.js';
import { getPacketDetail, getChannelMessageHistory, getRecentMessageTags, getRecentPacketEvents, getRecentPackets } from '../repositories/packetReads.js';
import { readCurrentVisibilityGeneration as getPublicVisibilityGeneration, readReadyVisibilityGeneration as getPublicResponseGeneration } from '../privacy/authority.js';
import { analyticsBackfillQuery, analyticsQuery, pool, query, withTransaction } from '../db/runtime.js';
import {
  autoLinkOwnerNodeIds,
  buildOwnerDashboard,
  getOwnerCredentialGeneration,
  invalidateOwnerNodeIdCache,
  resolveOwnerNodeIds,
  verifyMqttCredentials,
} from '../owner/ownerAccess.js';
import { encryptOwnerSession, getOwnerSession, isSecureRequest } from '../owner/ownerSession.js';
import { getResolveCache, setResolveCache, getHeldPath, setHeldPath } from '../path-beta/resolveCache.js';
import type { createPathResolutionRuntime } from '../path-beta/liveResolution.js';
import type { ReadIngestHealth } from '../ingest/health.js';
import { maskDecodedPathNodes } from '../stats/maskDecodedPathNodes.js';
import {
  COVERAGE_LIMITER,
  EXPENSIVE_LIMITER,
  EXPORT_LIMITER,
  NODES_LIMITER,
  OWNER_LOGIN_LIMITER,
  OWNER_LOGIN_USERNAME_LIMITER,
  PACKET_DETAIL_LIMITER,
  PATH_BETA_LIMITER,
  PATH_LEARNING_LIMITER,
  STATS_CHARTS_LIMITER,
} from './bootstrap/limiters.js';
import { createHealthRoutes } from './routes/health.js';
import { registerMiscRoutes } from './routes/misc.js';
import { registerFeedRegionRoute } from './routes/feedRegions.js';
import { registerNodeRoutes } from './routes/nodes.js';
import nodeStatusRoutes from './routes/nodeStatus.js';
import radioRoutes from './routes/radio.js';
import { registerCoverageRoutes } from './routes/coverage.js';
import { registerPlannedCoverageRoutes } from './routes/plannedCoverage.js';
import { registerOwnerRoutes } from './routes/owner.js';
import { reconcileOwnerAuthorization } from '../owner/ownerAclReconciler.js';
import {
  revokeOwnerGrant,
  createOwnerSession,
  isOwnerSessionActive,
  revokeOwnerSession,
  revokeOwnerSessionsForUsername,
  touchOwnerSession,
} from '../owner/ownerAuth.js';
import { registerPathingRoutes } from './routes/pathing.js';
import { registerStatsRoutes } from './routes/stats.js';
import { registerTelemetryRoutes } from './routes/telemetry.js';
import { createNodeRepository } from '../repositories/nodes.js';
import { createPlannedCoverageRepository } from '../repositories/plannedCoverage.js';
import { registerSpamRoutes } from './routes/spam.js';
import { registerTopologyRoutes } from './routes/topology.js';
import { registerRegionsRoutes } from './routes/regions.js';
import { registerActivityTimelineRoutes } from './routes/activityTimeline.js';
import { registerRfValidationRoutes } from './routes/rfValidation.js';
import { registerExportRoutes } from './routes/exports.js';
import { registerProductFeatureRoutes } from './routes/productFeatures.js';
import { requireLocalOnly } from './utils/localOnly.js';
import { networkFilters } from '../platform/query/networkFilters.js';
import { normalizeObserverQuery } from './utils/observer.js';
import {
  PublicAllScopeForbiddenError,
  InvalidPublicNetworkScopeError,
  resolvePublicNetworkScope,
} from '../http/requestScope.js';
import { assertUniqueRouteRegistry } from './routeRegistry.js';
import { assertContractCoverage } from './contracts.js';
import { ApiInputError, wrapAsyncHandlers } from './errors.js';
import { createOwnerSessionGuard } from './ownerSessionGuard.js';
import { withHeavyWorkAdmission } from '../analysis/heavyWorkAdmission.js';

export function createApiRuntime(healthRuntime: HealthRuntime, pathResolution: ReturnType<typeof createPathResolutionRuntime>, readIngestHealth: ReadIngestHealth) {
  const { resolvePool, slowMode } = pathResolution;
  const router = Router();
  const caches = createApiCaches();
  const { statsCache, inferredNodesCache, inferredNodesInflight, nodeLinksCache, nodeLinksInflight, chartsCache, chartsInflight, ownerLiveCache } = caches;
  const health = createHealthRoutes(healthRuntime, readIngestHealth);
  // Anonymous cross-network aggregation is not a public API capability. Operator
  // diagnostics must use separately authenticated/local-only entry points.
  router.use((req, res, next) => {
    try {
      resolvePublicNetworkScope(req.query['network'], req.headers);
      normalizeObserverQuery(req.query['observer']);
    } catch (error) {
      if (
        !(error instanceof PublicAllScopeForbiddenError)
        && !(error instanceof InvalidPublicNetworkScopeError)
        && !(error instanceof ApiInputError)
      ) {
        next(error);
        return;
      }
      res.status(400).json({
        error: error instanceof PublicAllScopeForbiddenError
          ? 'The all-network scope is not available on public endpoints'
          : 'Invalid public request scope',
      });
      return;
    }
    next();
  });
  router.use(health.router);
  router.use(nodeStatusRoutes);
  router.use(radioRoutes);
  registerProductFeatureRoutes(router, query, getPublicResponseGeneration);
  const OWNER_COOKIE_NAME = 'meshcore_owner_session';
  // 7 days: revocation is now immediate via the credential-generation check
  // (BUG-010), so a long cookie lifetime no longer delays incident response.
  const OWNER_SESSION_TTL_MS = 7 * 24 * 60 * 60 * 1000;
  const OWNER_LAST_HOP_CACHE_TTL_MS = 60 * 60 * 1000;
  const MQTT_USERNAME_MAX_LEN = 128;
  const MQTT_PASSWORD_MAX_LEN = 128;

  function hasControlChars(value: string): boolean {
    return /[\u0000-\u001F\u007F]/.test(value);
  }

  function getRouteOwnerSession(req: Request) {
    return getOwnerSession(req, OWNER_COOKIE_NAME);
  }

  const requireOwnerSession = createOwnerSessionGuard({
    ownerCookieName: OWNER_COOKIE_NAME,
    getOwnerSession: getRouteOwnerSession,
    getOwnerCredentialGeneration,
    isOwnerSessionActive,
    touchOwnerSession,
    resolveOwnerNodeIds,
  });

  registerCoverageRoutes(router, {
    coverageLimiter: COVERAGE_LIMITER,
    networkFilters,
    query,
  });
  registerPlannedCoverageRoutes(router, {
    coverageLimiter: COVERAGE_LIMITER,
    plannedCoverageRepository: createPlannedCoverageRepository(pool),
  });
  const closeNodes = registerNodeRoutes(router, {
    getNodes,
    getNodeHistory,
    getNodeAdverts,
    getTopAdvertingRepeaters,
    nodeRepository: createNodeRepository(query),
    requireLocalOnly,
    networkFilters,
    getPublicVisibilityGeneration: getPublicResponseGeneration,
    inferredNodesCache,
    inferredNodesInflight,
    inferredNodesCacheTtlMs: INFERRED_NODES_CACHE_TTL_MS,
    nodeLinksCache,
    nodeLinksInflight,
    nodeLinksCacheTtlMs: NODE_LINKS_CACHE_TTL_MS,
    nodesLimiter: NODES_LIMITER,
  });
  registerMiscRoutes(router, {
    query,
    getRecentPackets,
    getRecentPacketEvents,
    getPacketDetail,
    getChannelMessageHistory,
    getRecentMessageTags,
    getPublicVisibilityGeneration,
    packetDetailLimiter: PACKET_DETAIL_LIMITER,
  });
  const closeFeedRegions = registerFeedRegionRoute(router, analyticsQuery, getPublicResponseGeneration);
  const ownerService = registerOwnerRoutes(router, {
    ownerCookieName: OWNER_COOKIE_NAME,
    ownerLiveCacheTtlMs: OWNER_LIVE_CACHE_TTL_MS,
    ownerLiveCache,
    ownerDashboardCacheTtlMs: OWNER_DASHBOARD_CACHE_TTL_MS,
    ownerLastHopCacheTtlMs: OWNER_LAST_HOP_CACHE_TTL_MS,
    ownerSessionTtlMs: OWNER_SESSION_TTL_MS,
    mqttUsernameMaxLen: MQTT_USERNAME_MAX_LEN,
    mqttPasswordMaxLen: MQTT_PASSWORD_MAX_LEN,
    ownerLoginLimiter: OWNER_LOGIN_LIMITER,
    ownerLoginUsernameLimiter: OWNER_LOGIN_USERNAME_LIMITER,
    hasControlChars,
    verifyMqttCredentials,
    resolveOwnerNodeIds,
    autoLinkOwnerNodeIds,
    buildOwnerDashboard,
    encryptOwnerSession,
    isSecureRequest,
    getOwnerSession: getRouteOwnerSession,
    requireOwnerSession,
    getOwnerCredentialGeneration,
    createOwnerSession,
    isOwnerSessionActive,
    touchOwnerSession,
    revokeOwnerSession,
    revokeOwnerSessionsForUsername,
    invalidateOwnerNodeIdCache,
    revokeOwnerGrant,
    reconcileOwnerAuthorization,
    query,
    withTransaction,
  });
  registerPathingRoutes(router, {
    pathBetaLimiter: PATH_BETA_LIMITER,
    pathLearningLimiter: PATH_LEARNING_LIMITER,
    getResolveCache,
    setResolveCache,
    getHeldPath,
    setHeldPath,
    resolvePool,
    slowMode,
    getPublicVisibilityGeneration,
    getMultibytePathSegments,
    query,
  });
  const statsService = registerStatsRoutes(router, {
    statsCache,
    statsCacheTtlMs: STATS_CACHE_TTL_MS,
    chartsCache,
    chartsCacheTtlMs: CHARTS_CACHE_TTL_MS,
    chartsSnapshotStaleTtlMs: CHARTS_CACHE_STALE_TTL_MS,
    chartsInflight,
    expensiveLimiter: EXPENSIVE_LIMITER,
    statsChartsLimiter: STATS_CHARTS_LIMITER,
    networkFilters,
    query,
    analyticsQuery,
    analyticsBackfillQuery,
    getPublicVisibilityGeneration: getPublicResponseGeneration,
    maskDecodedPathNodes,
    runHeavyWork: (workload, task) => withHeavyWorkAdmission({ pool, workload, task, requestRegionHandoff: true }),
  });
  registerTelemetryRoutes(router, { query });
  registerSpamRoutes(router, { expensiveLimiter: EXPENSIVE_LIMITER, getPublicVisibilityGeneration: getPublicResponseGeneration });
  const closeTopology = registerTopologyRoutes(router, {
    query,
    networkFilters,
    getPublicVisibilityGeneration: getPublicResponseGeneration,
    limiter: EXPENSIVE_LIMITER,
  });
  registerRegionsRoutes(router, {
    query,
    networkFilters,
    limiter: EXPENSIVE_LIMITER,
    getPublicVisibilityGeneration: getPublicResponseGeneration,
  });
  const closeTimeline = registerActivityTimelineRoutes(router, {
    query,
    networkFilters,
    limiter: STATS_CHARTS_LIMITER,
    getPublicVisibilityGeneration: getPublicResponseGeneration,
  });
  registerRfValidationRoutes(router, {
    query,
    networkFilters,
    limiter: EXPENSIVE_LIMITER,
  });
  registerExportRoutes(router, {
    query,
    networkFilters,
    exportLimiter: EXPORT_LIMITER,
    getPublicVisibilityGeneration,
    requireLocalOnly,
  });

  assertUniqueRouteRegistry(router);
  assertContractCoverage(router);
  wrapAsyncHandlers(router);

  let started = false;
  let closed = false;
  return {
    router,
    ownerService,
    startBackgroundWork() {
      if (started || closed) return;
      started = true;
      statsService.startSummaryWarmup();
      health.start();
    },
    close() {
      if (closed) return;
      closed = true;
      health.close();
      statsService.close();
      ownerService.close();
      closeTimeline();
      closeFeedRegions();
      closeNodes();
      closeTopology();
      caches.close();
    },
  };
}
