import { boundedIntegerSetting } from '../platform/config/boundedNumber.js';

// A process can serve exactly one signed network. Never infer it from a request,
// MQTT topic or the list of legacy feeds the ingest process subscribes to.
const trial = { origin: 'https://dev.ukmesh.com', network: 'test', topicRoot: 'meshcore-test' } as const;
const live = { origin: 'https://www.ukmesh.com', network: 'ukmesh', topicRoot: 'meshcore' } as const;

function deviceSite(env: NodeJS.ProcessEnv) {
  const dev = env['UKMESH_DEVICE_ENV'] === 'dev' && env['UKMESH_DEVICE_ORIGIN'] === trial.origin;
  const production = env['UKMESH_DEVICE_ENV'] === 'production' && env['UKMESH_DEVICE_ORIGIN'] === live.origin
    && env['UKMESH_DEVICE_TEMPORARY'] === 'false' && env['MQTT_SELF_ENROLLMENT'] === 'false';
  return { ...(production ? live : trial), dev, production, enabled: dev || production };
}

export const { origin, network, topicRoot } = deviceSite(process.env);
export const audience = new URL(origin).hostname;
export const day = 86_400_000;
export const matchAllowance = 30_000;
export const iatas = [
  'ABZ','BFS','BHD','BHX','BLK','BOH','BRS','BZZ','CAX','CBG','CEG','CWL','DND','DSA','EDI',
  'EMA','EXT','FAB','GLA','GLO','HUY','INV','IOM','JER','KOI','LBA','LCY','LDY','LGW','LHR',
  'LPL','LTN','MAN','MME','NCL','NQY','NWI','PIK','SEN','SOU','STN','SYY','WIC','YEO',
] as const;

export function deviceConfig(env: NodeJS.ProcessEnv = process.env) {
  const site = deviceSite(env);
  const flag = (name: string) => site.enabled && env['UKMESH_DEVICE_' + name] === 'true';
  const limit = (name: string, fallback: number, maximum: number) => {
    const key = 'UKMESH_DEVICE_' + name;
    return site.enabled ? boundedIntegerSetting(key, env[key], fallback, 1, maximum) : fallback;
  };
  // Ephemeral DEV trials can never inherit approval or a durable publishing grant.
  const temporary = flag('TEMPORARY');
  return {
    ...site, temporary, registration: flag('REGISTRATION'), transport: flag('MQTT'), promotion: !temporary && flag('PROMOTION'),
    operator: flag('OPERATOR'), migration: site.dev && !temporary && flag('MIGRATION'),
    starts: limit('STARTS_PER_HOUR', 5, 100), daily: limit('OWNER_DAILY', 3, 100),
    devices: limit('OWNER_TOTAL', 5, 500), global: limit('GLOBAL_DAILY', 50, 10000),
    challengeMs: limit('CHALLENGE_SECONDS', 600, 600) * 1000,
    maturityMs: limit('WITNESS_DAYS', 7, 90) * day,
    sessions: limit('MAX_SESSIONS', 128, 4096),
    keyBudget: limit('KEY_PER_MINUTE', 180, 3600), ownerBudget: limit('OWNER_PER_MINUTE', 540, 18000),
    maxRows: limit('EVIDENCE_ROWS', 5_000_000, 100_000_000),
  };
}
export type DeviceConfig = ReturnType<typeof deviceConfig>;
export type DeviceState = 'registered'|'probation'|'review'|'trusted'|'quarantined'|'revoked';
export class DeviceError extends Error {
  constructor(readonly category: string, readonly status = 409) { super(category); }
}
