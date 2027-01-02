import { deviceContracts, verificationContracts } from './deviceContracts.js';
import type { Router } from 'express';
import { listRegisteredRoutes } from './routeRegistry.js';
import { WEB_VITAL_SCHEMA } from '../telemetry/webVitals.js';

export type ContractAccess = 'public' | 'test' | 'owner' | 'operator';
export type HttpMethod = 'GET' | 'POST' | 'DELETE';

export type ApiContract = {
  method: HttpMethod;
  path: string;
  access: ContractAccess;
  summary: string;
  requestSchema?: Record<string, unknown>;
  responseSchema?: Record<string, unknown>;
  queryParameters?: readonly Record<string, unknown>[];
  additionalResponses?: Readonly<Record<string, {
    description: string;
    responseSchema: Record<string, unknown>;
  }>>;
};

const ERROR_SCHEMA = {
  type: 'object',
  required: ['error'],
  properties: { error: { type: 'string' } },
  additionalProperties: false,
};

const PLANNED_NODE_PAGE_SCHEMA = {
  type: 'object',
  required: ['items', 'nextCursor'],
  properties: {
    items: {
      type: 'array',
      items: {
        type: 'object',
        required: ['id', 'name', 'lat', 'lon', 'publishedAt', 'expiresAt'],
        properties: {
          id: { type: 'string', format: 'uuid' },
          name: { type: 'string', maxLength: 100 },
          lat: { type: 'number', minimum: -90, maximum: 90 },
          lon: { type: 'number', minimum: -180, maximum: 180 },
          heightM: { type: ['number', 'null'], minimum: 0, maximum: 500 },
          region: { type: ['string', 'null'], pattern: '^[A-Z0-9]{2,8}$' },
          publishedAt: { type: 'string', format: 'date-time' },
          expiresAt: { type: 'string', format: 'date-time' },
        },
        additionalProperties: false,
      },
    },
    nextCursor: { type: ['string', 'null'] },
  },
  additionalProperties: false,
};

const SLOW_MODE_STATUS_SCHEMA = {
  type: 'object',
  required: ['enabled', 'windowMs', 'pending', 'pendingMax'],
  properties: {
    enabled: { type: 'boolean' },
    windowMs: { type: 'integer', minimum: 0 },
    pending: { type: 'integer', minimum: 0 },
    pendingMax: { type: 'integer', minimum: 1 },
  },
  additionalProperties: false,
};

const SLOW_MODE_PENDING_SCHEMA = {
  type: 'object',
  required: ['status', 'remainingMs', 'windowMs'],
  properties: {
    status: { type: 'string', const: 'pending' },
    remainingMs: { type: 'integer', minimum: 0 },
    windowMs: { type: 'integer', minimum: 0 },
  },
  additionalProperties: false,
};

const FEED_MESSAGE_HISTORY_SCHEMA = {
  type: 'array',
  maxItems: 50,
  items: {
    type: 'object',
    required: ['time', 'packet_hash', 'packet_type'],
    properties: {
      time: { type: 'string', format: 'date-time' },
      packet_hash: { type: 'string' },
      packet_type: { type: 'integer', const: 5 },
      summary: { type: ['string', 'null'] },
    },
    additionalProperties: true,
  },
};

const OWNER_PACKET_SHARING_SCHEMA = {
  type: 'object',
  required: ['nodeId', 'featureEnabled', 'enabled', 'destinations'],
  properties: {
    nodeId: { type: 'string', pattern: '^[0-9A-Fa-f]{64}$' },
    featureEnabled: { type: 'boolean' },
    enabled: { type: 'boolean' },
    destinations: {
      type: 'array',
      items: {
        type: 'object',
        required: ['id', 'name', 'websiteUrl', 'description', 'configured', 'selected', 'lastForwardedAt'],
        properties: {
          id: { type: 'string', pattern: '^[a-z0-9][a-z0-9_-]{0,63}$' },
          name: { type: 'string', minLength: 1, maxLength: 120 },
          websiteUrl: { type: ['string', 'null'], format: 'uri', maxLength: 2_048 },
          description: { type: ['string', 'null'], maxLength: 160 },
          configured: { type: 'boolean' },
          selected: { type: 'boolean' },
          lastForwardedAt: { type: ['string', 'null'], format: 'date-time' },
        },
        additionalProperties: false,
      },
    },
  },
  additionalProperties: false,
};

const OWNER_PUBLIC_FEED_SCHEMA = {
  type: 'object',
  required: [
    'featureEnabled',
    'configured',
    'brokerUrl',
    'enabled',
    'nodeCount',
    'eligible',
    'recentPacketCount',
    'topicFilters',
    'lastForwardedAt',
  ],
  properties: {
    featureEnabled: { type: 'boolean' },
    configured: { type: 'boolean' },
    brokerUrl: { type: ['string', 'null'], format: 'uri', maxLength: 2_048 },
    enabled: { type: 'boolean' },
    nodeCount: { type: 'integer', minimum: 0 },
    eligible: { type: 'boolean' },
    recentPacketCount: { type: 'integer', minimum: 0 },
    topicFilters: {
      type: 'array',
      maxItems: 1,
      items: { type: 'string', pattern: '^public/\\+/\\+/packets$' },
    },
    lastForwardedAt: { type: ['string', 'null'], format: 'date-time' },
  },
  additionalProperties: false,
};

const REGION_MEMBER_SCHEMA = {
  type: 'object',
  required: ['nodeId', 'name', 'role', 'lat', 'lon', 'packets', 'isBridge'],
  properties: {
    nodeId: { type: 'string', pattern: '^[0-9A-F]{64}$' },
    name: { type: ['string', 'null'] },
    role: { type: ['integer', 'null'] },
    lat: { type: ['number', 'null'], minimum: -90, maximum: 90 },
    lon: { type: ['number', 'null'], minimum: -180, maximum: 180 },
    packets: { type: 'integer', minimum: 0 },
    isBridge: { type: 'boolean' },
  },
  additionalProperties: false,
};

const REGION_SUMMARY_SCHEMA = {
  type: 'object',
  required: ['generatedAt', 'windowDays', 'regions'],
  properties: {
    generatedAt: { type: ['string', 'null'], format: 'date-time' },
    windowDays: { type: ['integer', 'null'], minimum: 1, maximum: 365 },
    regions: {
      type: 'array',
      items: {
        type: 'object',
        required: ['name', 'packetsTotal', 'memberCount', 'repeaterMemberCount', 'confidence', 'members'],
        properties: {
          name: { type: 'string', minLength: 1, maxLength: 64 },
          packetsTotal: { type: 'integer', minimum: 0 },
          memberCount: { type: 'integer', minimum: 0 },
          repeaterMemberCount: { type: 'integer', minimum: 0 },
          confidence: { type: 'string', enum: ['confirmed', 'probable', 'single'] },
          firstSeen: { type: ['string', 'null'], format: 'date-time' },
          lastSeen: { type: ['string', 'null'], format: 'date-time' },
          members: { type: 'array', items: REGION_MEMBER_SCHEMA },
          footprint: {
            description: 'Estimated GeoJSON MultiPolygon coordinates. Empty when no local area is supported.',
            type: 'array', items: {
              type: 'array', minItems: 1, items: {
                type: 'array', minItems: 4, items: {
                  type: 'array', minItems: 2, maxItems: 2, items: { type: 'number' },
                },
              },
            },
          },
        },
        additionalProperties: false,
      },
    },
  },
  additionalProperties: false,
};

const REGION_REPEATERS_SCHEMA = {
  type: 'object',
  required: ['generatedAt', 'repeaters'],
  properties: {
    generatedAt: { type: ['string', 'null'], format: 'date-time' },
    repeaters: {
      type: 'array',
      items: {
        type: 'object',
        required: ['nodeId', 'status', 'evidence', 'scopedPackets', 'unscopedPackets7d', 'regions'],
        properties: {
          nodeId: { type: 'string', pattern: '^[0-9A-F]{64}$' },
          name: { type: ['string', 'null'] },
          role: { type: ['integer', 'null'] },
          lat: { type: ['number', 'null'], minimum: -90, maximum: 90 },
          lon: { type: ['number', 'null'], minimum: -180, maximum: 180 },
          status: { type: 'string', enum: ['green', 'red'] },
          evidence: { type: 'string' },
          scopedPackets: { type: 'integer', minimum: 0 },
          unscopedPackets7d: { type: 'integer', minimum: 0 },
          regions: { type: 'object', additionalProperties: { type: 'integer', minimum: 0 } },
        },
        additionalProperties: false,
      },
    },
  },
  additionalProperties: false,
};

const UNATTRIBUTED_CLUSTER_SCHEMA = {
  type: 'object',
  required: ['id', 'lat', 'lon', 'packets', 'nodeCount', 'firstSeen', 'lastSeen', 'topNodes'],
  properties: {
    id: { type: 'string', pattern: '^u[0-9]{1,3}$' },
    lat: { type: 'number', minimum: -90, maximum: 90 },
    lon: { type: 'number', minimum: -180, maximum: 180 },
    packets: { type: 'integer', minimum: 1 },
    nodeCount: { type: 'integer', minimum: 0 },
    firstSeen: { type: ['string', 'null'], format: 'date-time' },
    lastSeen: { type: ['string', 'null'], format: 'date-time' },
    topNodes: {
      type: 'array',
      items: {
        type: 'object',
        required: ['nodeId', 'name', 'lat', 'lon', 'packets'],
        properties: {
          nodeId: { type: 'string', pattern: '^[0-9A-F]{64}$' },
          name: { type: ['string', 'null'] },
          lat: { type: 'number', minimum: -90, maximum: 90 },
          lon: { type: 'number', minimum: -180, maximum: 180 },
          packets: { type: 'integer', minimum: 1 },
        },
        additionalProperties: false,
      },
    },
  },
  additionalProperties: false,
};

const REGION_UNATTRIBUTED_SCHEMA = {
  type: 'object',
  required: ['generatedAt', 'windowDays', 'clusters', 'totals'],
  properties: {
    generatedAt: { type: ['string', 'null'], format: 'date-time' },
    windowDays: { type: ['integer', 'null'], minimum: 1, maximum: 365 },
    clusters: { type: 'array', items: UNATTRIBUTED_CLUSTER_SCHEMA },
    totals: {
      type: 'object',
      required: ['clusters', 'packets', 'nodes'],
      properties: {
        clusters: { type: 'integer', minimum: 0 },
        packets: { type: 'integer', minimum: 0 },
        nodes: { type: 'integer', minimum: 0 },
      },
      additionalProperties: false,
    },
  },
  additionalProperties: false,
};

const REGION_SCOPE_SCHEMA = {
  type: 'object',
  required: ['nodeId', 'status', 'evidence', 'scopedPackets', 'unscopedPackets7d', 'regions'],
  properties: {
    nodeId: { type: 'string', pattern: '^[0-9A-F]{64}$' },
    name: { type: ['string', 'null'] },
    role: { type: ['integer', 'null'] },
    lat: { type: ['number', 'null'], minimum: -90, maximum: 90 },
    lon: { type: ['number', 'null'], minimum: -180, maximum: 180 },
    status: { type: 'string', enum: ['green', 'red', 'unobserved'] },
    evidence: { type: 'string' },
    scopedPackets: { type: 'integer', minimum: 0 },
    unscopedPackets7d: { type: 'integer', minimum: 0 },
    regions: {
      type: 'array',
      items: {
        type: 'object',
        required: ['region', 'packets'],
        properties: {
          region: { type: 'string', minLength: 1, maxLength: 64 },
          packets: { type: 'integer', minimum: 0 },
        },
        additionalProperties: false,
      },
    },
  },
  additionalProperties: false,
};

function humanize(path: string): string {
  return path
    .replace(/^\/v1\//, '')
    .replace(/[/:.-]+/g, ' ')
    .replace(/\b(id|api)\b/gi, (word) => word.toUpperCase())
    .trim();
}

function contracts(
  method: HttpMethod,
  paths: readonly string[],
  access: ContractAccess,
): ApiContract[] {
  return paths.map((path) => ({
    method,
    path,
    access,
    summary: `${method === 'GET' ? 'Read' : method === 'POST' ? 'Create or run' : 'Delete'} ${humanize(path)}`,
  }));
}

const PUBLIC_GET = [
  '/activity/timeline',
  '/companion-activity',
  '/coverage',
  '/coverage/:nodeId',
  '/coverage/planned/:planId',
  '/feed/messages',
  '/feed/regions',
  '/health',
  '/inferred-nodes',
  '/links/:id/history',
  '/mqtt-nodes',
  '/node-status/history',
  '/node-status/latest',
  '/nodes',
  '/nodes/:id/adverts',
  '/nodes/:id/history',
  '/nodes/:id/links',
  '/nodes/map',
  '/nodes/top-adverts',
  '/observer-activity',
  '/stats/observers/live',
  '/observers/health',
  '/packets/:hash',
  '/packets/recent',
  '/path-beta/multibyte-paths',
  '/path-beta/resolve',
  '/path-beta/resolve-multi',
  '/path-beta/slow-mode',
  '/path-lazy/resolve',
  '/path-learning',
  '/planned-nodes',
  '/radio-history',
  '/radio-stats',
  '/regions/repeaters',
  '/regions/summary',
  '/regions/unattributed',
  '/repeaters/:id/scope',
  '/repeaters/firmware',
  '/rf-validation',
  '/runtime-config',
  '/spam/messages/incidents',
  '/spam/messages/incidents/:id',
  '/spam/messages/status',
  '/spam/observers',
  '/spam/packet/:id/observers',
  '/spam/suspects',
  '/stats',
  '/stats/charts',
  '/topology',
  '/v1',
  '/v1/openapi.yaml',
] as const;

const OWNER_GET = [
  '/owner/alert-deliveries',
  '/owner/alert-rules',
  '/owner/csrf',
  '/owner/live',
  '/owner/live-last-hop',
  '/owner/packet-sharing',
  '/owner/public-feed',
  '/owner/session',
] as const;

export const API_CONTRACTS: readonly ApiContract[] = [
  ...deviceContracts,
  ...contracts('GET', ['/mqtt-enrollment/options'], 'public'),
  ...contracts('POST', ['/mqtt-enrollment/start', '/mqtt-enrollment/prove', '/mqtt-enrollment/status'], 'public'),
  ...contracts('GET', PUBLIC_GET, 'public'),
  // Bulk exports are an operator-local tool (requireLocalOnly): not a public
  // download. Keep their contracts beside the operator surface so the docs do
  // not advertise them as anonymous routes.
  ...contracts('GET', ['/v1/exports/nodes.:format', '/v1/exports/path.gpx'], 'operator'),
  ...contracts('GET', ['/local/test-diagnostics'], 'test'),
  ...contracts('GET', OWNER_GET, 'owner'),
  ...contracts('POST', ['/coverage/planned', '/observers/register', '/telemetry/frontend-error'], 'public'),
  { method: 'POST', path: '/telemetry/web-vitals', access: 'public', summary: 'Record one anonymous document Web Vital',
    requestSchema: WEB_VITAL_SCHEMA, responseSchema: { type: 'object', required: ['ok'], properties: { ok: { const: true } }, additionalProperties: false } } satisfies ApiContract,
  ...contracts('POST', [
    '/owner/alert-rules',
    '/owner/alert-rules/:id/test',
    '/owner/login',
    '/owner/logout',
    '/owner/packet-sharing',
    '/owner/public-feed',
    '/owner/remove-repeater',
    '/owner/sessions/revoke-all',
  ], 'owner'),
  ...contracts('DELETE', ['/coverage/planned/:planId'], 'public'),
  ...contracts('DELETE', ['/owner/alert-rules/:id'], 'owner'),
].map((contract): ApiContract => {
  if (contract.path === '/stats') {
    return {
      ...contract,
      summary: 'Read the public node inventory and legacy receiver statistics',
      responseSchema: {
        type: 'object', additionalProperties: true,
        properties: {
          packetsDay: { type: 'integer', minimum: 0,
            description: 'Legacy 24-hour count requiring a receiver ID. Use the charts summary for all eligible packet receptions and its exact cutoff.' },
          internationalAsOf: { type: ['string', 'null'], format: 'date-time',
            description: 'Query time for the node inventory and one-hour international count.' },
          internationalStatus: { type: 'string', enum: ['reported', 'below-threshold'],
            description: 'Reporting requires at least 20 accumulated adverts across eligible nodes heard in the last seven days. Below that, the legacy numeric zero is a placeholder.' },
          internationalNodes: { type: 'integer', minimum: 0,
            description: 'Eligible public nodes heard within one hour. Monitored European land areas cover Ireland, the Netherlands, Belgium, Germany, Denmark, France, Spain, Italy, Sweden, Norway, Finland and Poland. UK and Crown dependency exclusions use uk-operational-v1. A 250 m allowance applies to generalised coastlines, excluding land borders.' },
          internationalLastCountry: { type: ['string', 'null'] },
          internationalLastSeen: { type: ['string', 'null'] },
        },
      },
    };
  }
  if (contract.path === '/stats/charts') {
    return {
      ...contract,
      summary: 'Read the complete chart snapshot or selected statistics sections',
      queryParameters: [
        { name: 'network', in: 'query', required: false, schema: { type: 'string' } },
        { name: 'observer', in: 'query', required: false, schema: { type: 'string', pattern: '^[A-Fa-f0-9]{64}$' } },
        { name: 'sections', in: 'query', required: false,
          description: 'One to five distinct comma-separated section names. Omit for the backward-compatible full snapshot. Selection order is canonicalized; summary and snapshot metadata are always included. The full origin snapshot remains cached by network and privacy generation; observer snapshots are never persisted. Responses require HTTP revalidation.',
          schema: { type: 'string', maxLength: 80, pattern: '^(overview|traffic|observers|paths|signal)(,(overview|traffic|observers|paths|signal)){0,4}$' } },
      ],
      responseSchema: {
        type: 'object', required: ['snapshot', 'summary'], additionalProperties: true,
        properties: {
          snapshot: { type: 'object', required: ['status', 'generatedAt', 'scope', 'visibilityGeneration'], properties: {
            status: { const: 'complete', type: 'string' }, generatedAt: { type: 'string', format: 'date-time' },
            windowEnd: { type: 'string', format: 'date-time',
              description: 'Exclusive UTC cutoff for reception and radio bins. Older snapshots may only identify publication time.' },
            scope: { type: 'string' }, visibilityGeneration: { type: 'integer', minimum: 1 },
          } },
          summary: { type: 'object', required: ['totalPackets24h', 'totalPackets7d', 'uniqueRadios24h', 'peakHour', 'peakHourCount'],
            properties: { totalPackets24h: { type: 'number', minimum: 0,
              description: 'Sum of the hourly bins. Each admitted reception counts once even if the receiver is unknown. A packet can have multiple receptions.' }, totalPackets7d: { type: 'number', minimum: 0 },
              uniqueRadios24h: { type: 'number', minimum: 0 }, peakHour: { type: ['string', 'null'] }, peakHourCount: { type: 'number', minimum: 0 } } },
          representation: { type: 'object', required: ['sections', 'scope', 'visibilityGeneration'], additionalProperties: false,
            properties: { sections: { type: 'array', minItems: 1, maxItems: 5, uniqueItems: true,
              items: { type: 'string', enum: ['overview', 'traffic', 'observers', 'paths', 'signal'] } },
            scope: { type: 'object', required: ['network', 'observer'], additionalProperties: false,
              properties: { network: { type: 'string' }, observer: { type: ['string', 'null'] } } },
            visibilityGeneration: { type: 'integer', minimum: 1 } } },
          packetsPerHour: { type: 'array',
            description: 'UTC hours intersecting [windowEnd − 24 hours, windowEnd). The first and last bins may be partial.',
            items: { type: 'object', properties: { hour: { type: 'string', format: 'date-time' },
              count: { type: 'integer', minimum: 0 } } } }, packetsPerDay: { type: 'array', items: { type: 'object' } },
          radiosPerHour: { type: 'array', items: { type: 'object' } }, radiosPerDay: { type: 'array', items: { type: 'object' } },
          packetTypes: { type: 'array', items: { type: 'object' } }, channelTraffic: { type: 'array', items: { type: 'object' } },
          routeTypes: { type: 'array', items: { type: 'object' } }, transportCodes: { type: 'array', items: { type: 'object' } },
          observerRegions: { type: 'array', items: { type: 'object' } }, observerDiversity: { type: 'object' },
          pathHashes: { type: 'object' }, hopDistribution: { type: 'array', items: { type: 'object' } },
          prefixCollisions: { type: 'array', items: { type: 'object' } }, pathDecodeTrend: { type: 'array', items: { type: 'object' } },
          signalSummary: { type: 'object' },
        },
      },
      additionalResponses: { '400': { description: 'Invalid, empty, duplicate or oversized sections selection', responseSchema: ERROR_SCHEMA } },
    };
  }
  if (contract.path === '/nodes/map') {
    return {
      ...contract,
      summary: 'List public map nodes, optionally matching current or former names',
      queryParameters: [
        {
          name: 'region', in: 'query', required: false,
          description: 'Optional case-sensitive Phase A region name (leading # accepted). Requires PUBLIC_FEATURE_REGION_SCOPING_ENABLED; disabled or invalid selections return 400. Omit for the existing network-wide view. Node and historical-link views use relay membership; recent packets use attributed transport scope.',
          schema: { type: 'string', pattern: '^#?[A-Za-z0-9][A-Za-z0-9_-]{0,63}$', maxLength: 65 },
        },
        {
          name: 'q', in: 'query', required: false,
          description: 'Case-insensitive literal substring of a current/former name, node key or IATA',
          schema: { type: 'string', maxLength: 160 },
        },
        {
          name: 'X-Map-Search', in: 'header', required: false,
          description: 'Alternative to q that keeps typed terms out of URLs. Send a single non-empty UTF-8 percent-encoded value (encodeURIComponent), up to 160 decoded characters. Do not also send q. Successful filtered responses use Cache-Control no-store and X-Map-Search-Applied 1.',
          schema: { type: 'string', minLength: 1, maxLength: 1440 },
        },
      ],
    };
  }
  if (contract.path === '/activity/timeline') {
    return {
      ...contract,
      summary: 'Read historical activity for the network or a named region',
      queryParameters: [{
        name: 'region', in: 'query', required: false,
        description: 'Case-sensitive public region name. Requires PUBLIC_FEATURE_REGION_SCOPING_ENABLED. A scoped response echoes the bare region name, counts attributed packets, and highlights current canonical region members.',
        schema: { type: 'string', pattern: '^#?[A-Za-z0-9][A-Za-z0-9_-]{0,63}$', maxLength: 65 },
      }],
    };
  }
  if (['/nodes', '/nodes/:id/links', '/packets/recent', '/path-beta/multibyte-paths'].includes(contract.path)) {
    return {
      ...contract,
      queryParameters: [{
        name: 'region', in: 'query', required: false,
        description: 'Optional case-sensitive Phase A region name (leading # accepted). Requires PUBLIC_FEATURE_REGION_SCOPING_ENABLED; disabled or invalid selections return 400. Omit for the existing network-wide view. Node and historical-link views use relay membership; recent packets use attributed transport scope.',
        schema: { type: 'string', pattern: '^#?[A-Za-z0-9][A-Za-z0-9_-]{0,63}$', maxLength: 65 },
      }],
    };
  }
  if (contract.path === '/path-beta/slow-mode') {
    return {
      ...contract,
      summary: 'Read slow-mode path resolution scheduler status',
      responseSchema: SLOW_MODE_STATUS_SCHEMA,
    };
  }
  if (contract.path === '/path-beta/resolve-multi') {
    return {
      ...contract,
      queryParameters: [{
        name: 'mode',
        in: 'query',
        required: false,
        schema: { type: 'string', enum: ['fast', 'slow'] },
      }],
      additionalResponses: {
        '202': {
          description: 'Slow-mode propagation window is still pending',
          responseSchema: SLOW_MODE_PENDING_SCHEMA,
        },
      },
    };
  }
  if (contract.path === '/regions/summary') {
    return {
      ...contract,
      summary: 'Read per-region scoped-traffic participation summary',
      responseSchema: REGION_SUMMARY_SCHEMA,
    };
  }
  if (contract.path === '/regions/repeaters') {
    return {
      ...contract,
      summary: 'List repeaters classified by region-capability',
      responseSchema: REGION_REPEATERS_SCHEMA,
    };
  }
  if (contract.path === '/regions/unattributed') {
    return {
      ...contract,
      summary: 'List geographic footprints of scoped traffic no public region name explains',
      responseSchema: REGION_UNATTRIBUTED_SCHEMA,
    };
  }
  if (contract.path === '/repeaters/:id/scope') {
    return {
      ...contract,
      summary: 'Read one repeater\'s region scoping detail',
      responseSchema: REGION_SCOPE_SCHEMA,
      additionalResponses: {
        '404': {
          description: 'The repeater is not known to the region-scope tables',
          responseSchema: ERROR_SCHEMA,
        },
      },
    };
  }
  if (contract.path === '/planned-nodes') {
    return { ...contract, summary: 'List explicitly published planned nodes', responseSchema: PLANNED_NODE_PAGE_SCHEMA };
  }
  if (contract.path === '/feed/regions') {
    return {
      ...contract,
      summary: 'List public observer region codes seen in the past seven days',
      queryParameters: [
        { name: 'network', in: 'query', required: false, schema: { type: 'string', enum: ['ukmesh', 'test'], default: 'ukmesh' } },
        { name: 'observer', in: 'query', required: false, schema: { type: 'string', pattern: '^[0-9A-Fa-f]{64}$' } },
      ],
      responseSchema: {
        type: 'object',
        required: ['network', 'observer', 'visibilityGeneration', 'regions'],
        properties: {
          network: { type: 'string', enum: ['ukmesh', 'test'] },
          observer: { type: ['string', 'null'], pattern: '^[0-9A-F]{64}$' },
          visibilityGeneration: { type: 'integer', minimum: 1 },
          regions: { type: 'array', uniqueItems: true, items: { type: 'string', pattern: '^[A-Z0-9]{2,8}$' } },
        },
        additionalProperties: false,
      },
    };
  }
  if (contract.path === '/feed/messages') {
    return {
      ...contract,
      summary: 'Read historical messages for one channel',
      responseSchema: FEED_MESSAGE_HISTORY_SCHEMA,
      queryParameters: [
        {
          name: 'channel',
          in: 'query',
          required: true,
          schema: { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9_-]*$', maxLength: 64 },
        },
        {
          name: 'limit',
          in: 'query',
          required: false,
          schema: { type: 'integer', minimum: 1, maximum: 50, default: 50 },
        },
      ],
    };
  }
  if (contract.path === '/observers/register') {
    return {
      ...contract,
      summary: 'Submit an observer registration for operator review',
      requestSchema: {
        type: 'object',
        required: ['publicKey', 'iata', 'contact'],
        properties: {
          publicKey: { type: 'string', pattern: '^[0-9A-Fa-f]{64}$' },
          iata: { type: 'string', pattern: '^[A-Za-z0-9]{2,8}$' },
          name: { type: 'string', maxLength: 100 },
          contact: { type: 'string', maxLength: 200 },
        },
        additionalProperties: false,
      },
    };
  }
  if (contract.path === '/owner/packet-sharing' && contract.method === 'GET') {
    return {
      ...contract,
      summary: 'Read owner packet-sharing settings',
      responseSchema: OWNER_PACKET_SHARING_SCHEMA,
      queryParameters: [{
        name: 'nodeId',
        in: 'query',
        required: false,
        schema: { type: 'string', pattern: '^[0-9A-Fa-f]{64}$' },
      }],
    };
  }
  if (contract.path === '/owner/packet-sharing' && contract.method === 'POST') {
    return {
      ...contract,
      summary: 'Update owner packet-sharing settings',
      requestSchema: {
        type: 'object',
        required: ['nodeId', 'enabled', 'destinationIds'],
        properties: {
          nodeId: { type: 'string', pattern: '^[0-9A-Fa-f]{64}$' },
          enabled: { type: 'boolean' },
          destinationIds: {
            type: 'array',
            maxItems: 32,
            items: { type: 'string', pattern: '^[a-z0-9][a-z0-9_-]{0,63}$' },
          },
        },
        additionalProperties: false,
      },
      responseSchema: {
        type: 'object',
        required: ['nodeId', 'enabled', 'destinationIds'],
        properties: {
          nodeId: { type: 'string', pattern: '^[0-9A-Fa-f]{64}$' },
          enabled: { type: 'boolean' },
          destinationIds: {
            type: 'array',
            maxItems: 32,
            items: { type: 'string', pattern: '^[a-z0-9][a-z0-9_-]{0,63}$' },
          },
        },
        additionalProperties: false,
      },
      additionalResponses: {
        '409': {
          description: 'One or more selected destinations are not configured',
          responseSchema: ERROR_SCHEMA,
        },
      },
    };
  }
  if (contract.path === '/owner/public-feed') {
    return {
      ...contract,
      summary: contract.method === 'GET'
        ? 'Read owner public-feed settings'
        : 'Update owner public-feed settings',
      ...(contract.method === 'GET'
        ? { responseSchema: OWNER_PUBLIC_FEED_SCHEMA }
        : {
            requestSchema: {
              type: 'object',
              required: ['enabled'],
              properties: { enabled: { type: 'boolean' } },
              additionalProperties: false,
            },
            responseSchema: OWNER_PUBLIC_FEED_SCHEMA,
            additionalResponses: {
              '409': {
                description: 'The public feed is not configured or the owner has no eligible packet activity',
                responseSchema: ERROR_SCHEMA,
              },
              '503': {
                description: 'The broker ACL could not be updated',
                responseSchema: ERROR_SCHEMA,
              },
            },
          }),
    };
  }
  return contract;
});

export const OPERATOR_CONTRACTS: readonly ApiContract[] = [
  ...verificationContracts,
  ...contracts('POST', ['/local-api/operator/login'], 'operator'),
  ...contracts('GET', [
    '/local-api/operator/session',
    '/local-api/observer-registrations',
    '/local-api/operations',
    '/local-api/operator/audit',
    '/local-api/ml-path-learner',
    '/local-api/health',
  ], 'operator'),
  ...contracts('POST', [
    '/local-api/operator/logout',
    '/local-api/observer-registrations/:id/action',
    '/local-api/jobs/:queue/:jobId/:action',
    '/local-api/planned-nodes/:id/publication',
  ], 'operator'),
];

export function contractKey(contract: Pick<ApiContract, 'method' | 'path'>): string {
  return `${contract.method} ${contract.path}`;
}

export function assertContractCoverage(router: Router): void {
  const registered = new Set(listRegisteredRoutes(router));
  const contracted = new Set(API_CONTRACTS.map(contractKey));
  const duplicateContracts = API_CONTRACTS
    .map(contractKey)
    .filter((key, index, keys) => keys.indexOf(key) !== index);
  const missing = [...registered].filter((key) => !contracted.has(key)).sort();
  const stale = [...contracted].filter((key) => !registered.has(key)).sort();
  if (duplicateContracts.length || missing.length || stale.length) {
    throw new Error([
      duplicateContracts.length ? `duplicate contracts: ${[...new Set(duplicateContracts)].join(', ')}` : '',
      missing.length ? `routes without contracts: ${missing.join(', ')}` : '',
      stale.length ? `contracts without routes: ${stale.join(', ')}` : '',
    ].filter(Boolean).join('; '));
  }
}

export const COMMON_ERROR_SCHEMA = ERROR_SCHEMA;
