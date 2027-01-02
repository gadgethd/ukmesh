import { devMqttUrl, devPacketTopic } from './mcrsBroker.js';

export type NetworkId = 'ukmesh' | 'test';
export type SiteId = 'ukmesh' | 'dev';

export type SiteConfig = {
  id: SiteId;
  displayName: string;
  footerName: string;
  network: NetworkId;
  networkFilter?: NetworkId;
  observerId?: string;
  appUrl: string;
  appHomeUrl: string;
  mapHomeUrl: string;
  mqttEnrollmentUrl: string;
  mqttEnrollmentTopic: string;
  embeddedTools?: {
    mapUrl: string;
    fullMapUrl: string;
    feedUrl: string;
    fullFeedUrl: string;
    packetFeedUrl: string;
  };
};

function localLinks() {
  // DEV images retain the loopback app build setting when served through the LAN gateway.
  if (!String(import.meta.env['VITE_APP_HOSTNAME'] ?? '').startsWith('127.0.0.1:') || typeof window === 'undefined') return;
  const { hostname, port, protocol } = window.location;
  const loopback = hostname === 'localhost' || hostname === '127.0.0.1' || hostname === '[::1]';
  const lan = /^(?:10\.\d+|192\.168|172\.(?:1[6-9]|2\d|3[01]))\.\d+\.\d+$/.test(hostname);
  const useLan = (lan || loopback) && ['8081', '8083', '8087'].includes(port);
  if (protocol !== 'http:' || (!useLan && !(loopback && ['3003', '3004', '3005', '5173'].includes(port)))) return;
  const base = (target: number) => `http://${hostname}:${target}`;
  const map = base(useLan ? 8081 : 3003);
  const embeddedTools = useLan && port === '8083' ? {
    mapUrl: `${base(8082)}/#/live?embed=1&theme=dark&lat=54.5&lon=-3.5&zoom=6`,
    fullMapUrl: `${base(8082)}/#/live`,
    feedUrl: `${base(8084)}/channels.html`,
    fullFeedUrl: `${base(8084)}/`,
    packetFeedUrl: `${base(8084)}/`,
  } : undefined;
  return { appUrl: map, mapHomeUrl: map, appHomeUrl: base(useLan ? 8083 : 5173), embeddedTools };
}

const devLinks = localLinks();
export const mountedTools = {
  mapUrl: '/tools/corescope/#/live?embed=1&theme=dark&lat=54.5&lon=-3.5&zoom=6',
  fullMapUrl: '/tools/corescope/#/live',
  feedUrl: '/tools/beacon/channels.html',
  fullFeedUrl: '/tools/beacon/',
  packetFeedUrl: '/tools/beacon/packets.html',
};
const mqttEnrollmentDefaults = {
  mqttEnrollmentUrl: 'wss://mqtt.ukmesh.com:443',
  mqttEnrollmentTopic: 'meshcore/{IATA}/{PUBLIC_KEY}/packets',
};
const ukmesh: SiteConfig = {
  id: 'ukmesh',
  displayName: 'UK Mesh',
  footerName: 'UK Mesh Network',
  network: 'ukmesh',
  networkFilter: 'ukmesh',
  appUrl: 'https://www.ukmesh.com/live-map',
  embeddedTools: mountedTools,
  appHomeUrl: 'https://www.ukmesh.com',
  mapHomeUrl: 'https://www.ukmesh.com/live-map',
  ...mqttEnrollmentDefaults,
  ...devLinks,
};

// Keep DEV hosts and test broker settings out of the public site bundle.
function devSite(): SiteConfig {
  const configured = import.meta.env.VITE_DEV_MQTT_URL?.trim() || mqttEnrollmentDefaults.mqttEnrollmentUrl;
  const devEnrollmentUrl = configured.startsWith('wss://') && URL.canParse(configured)
    ? configured : mqttEnrollmentDefaults.mqttEnrollmentUrl;
  const devHttpsTools = import.meta.env.VITE_DEV_TOOL_EMBEDS === 'true' ? mountedTools : undefined;
  return {
    id: 'dev',
    displayName: import.meta.env.VITE_SITE_DISPLAY_NAME?.trim() || 'UK Mesh Test',
    footerName: import.meta.env.VITE_SITE_FOOTER_NAME?.trim() || 'UK Mesh Test',
    network: 'test',
    networkFilter: 'test',
    observerId: import.meta.env.VITE_OBSERVER_ID?.trim().toLowerCase() || undefined,
    appUrl: import.meta.env.VITE_SITE_APP_URL?.trim() || 'https://test.ukmesh.com',
    appHomeUrl: import.meta.env.VITE_SITE_HOME_URL?.trim() || 'https://test.ukmesh.com',
    mapHomeUrl: import.meta.env.VITE_SITE_APP_URL?.trim() || 'https://test.ukmesh.com',
    mqttEnrollmentUrl: devEnrollmentUrl,
    mqttEnrollmentTopic: devEnrollmentUrl === mqttEnrollmentDefaults.mqttEnrollmentUrl
      ? mqttEnrollmentDefaults.mqttEnrollmentTopic
      : devPacketTopic,
    ...devLinks,
    ...(devHttpsTools && { embeddedTools: devHttpsTools }),
  };
}

const dev = import.meta.env.VITE_SITE === 'ukmesh' ? undefined : devSite();

export function getCurrentSite(): SiteConfig {
  if (!dev) return ukmesh;
  const siteEnv = String(import.meta.env['VITE_SITE'] ?? '').trim().toLowerCase();
  if (siteEnv === 'dev') return dev;
  if (siteEnv === 'ukmesh') return ukmesh;

  const networkEnv = String(import.meta.env['VITE_NETWORK'] ?? '').trim().toLowerCase();
  if (networkEnv === 'test') return dev;
  if (networkEnv === 'ukmesh') return ukmesh;

  if (typeof window !== 'undefined') {
    const host = window.location.hostname.toLowerCase();
    if (host === 'test.ukmesh.com' || host.includes('app-dev.ukmesh.com') || host === 'dev.ukmesh.com') {
      return dev;
    }
  }

  return ukmesh;
}

// Never offer to write a production broker on a preview or a different site.
export function hasMcrsFlasher(): boolean {
  if (typeof __UKMESH_PUBLIC_GUIDED__ !== 'undefined' && __UKMESH_PUBLIC_GUIDED__) {
    return typeof window !== 'undefined' && window.location.origin === 'https://www.ukmesh.com' && getCurrentSite().id === 'ukmesh';
  }
  return (import.meta.env.DEV || import.meta.env.VITE_BUILD_TARGET === 'dev-website')
    && getCurrentSite().id === 'dev' && dev?.mqttEnrollmentUrl === devMqttUrl;
}

export function observerRegistrationLink(): string {
  return hasMcrsFlasher() ? '/flash' : '/install#mqtt-registration';
}

export const hopReachEnabled = import.meta.env['VITE_HOPREACH_ENABLED'] === 'true';
