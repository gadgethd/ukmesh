export type PublicRouteComponent =
  | 'home'
  | 'feed'
  | 'live-map'
  | 'health-check'
  | 'hopreach'
  | 'repeater'
  | 'companion'
  | 'install'
  | 'docs'
  | 'owner'
  | 'open-source'
  | 'spam'
  | 'topology'
  | 'regions'
  | 'tropo'
  | 'stats'
  | 'contact'
  | 'privacy';

export type PublicRouteDefinition = {
  path: string;
  component?: PublicRouteComponent;
  redirectTo?: string;
  title?: string;
  description?: string;
  sitemap: boolean;
};

const packetFeed = {
  component: 'feed',
  title: 'Live Packet Feed — UK Mesh Network',
  description: 'Live LoRa adverts, messages and traceroutes from UK MeshCore observers.',
} as const;

export const PUBLIC_ROUTES: readonly PublicRouteDefinition[] = [
  {
    path: '/',
    component: 'home',
    title: 'UK Mesh Network — MeshCore LoRa Coverage & Live Map',
    description: 'Real-time analytics for the UK MeshCore LoRa mesh network. Live packet feed, repeater coverage maps, and install guides.',
    sitemap: true,
  },
  {
    path: '/contact',
    component: 'contact',
    title: 'Contact — UK Mesh Network',
    description: 'Get in touch with the UK Mesh operator about the site, the network, or adding your observer station.',
    sitemap: true,
  },
  {
    path: '/install',
    component: 'install',
    title: 'Install MeshCore — UK Mesh Network',
    description: 'Step-by-step guide to flash MeshCore firmware on a LoRa device and join the UK mesh network. No soldering, no special tools — just a browser and a USB cable.',
    sitemap: true,
  },
  { ...packetFeed, path: '/feed', sitemap: true },
  { ...packetFeed, path: '/feed/packets', sitemap: false },
  {
    path: '/stats',
    component: 'stats',
    title: 'Network Statistics — UK Mesh Network',
    description: 'Explore packet traffic, observer activity, decoded paths, and signal quality on the UK MeshCore network.',
    sitemap: true,
  },
  {
    path: '/live-map',
    component: 'live-map',
    title: 'Live Map — UK Mesh Network',
    description: 'Explore MeshCore nodes and paths on the CoreScope live map.',
    sitemap: false,
  },
  {
    path: '/hopreach',
    component: 'hopreach',
    title: 'HopReach — UK Mesh Network',
    description: 'View terrain-aware coverage, plan repeater sites and replay observed MeshCore traffic.',
    sitemap: false,
  },
  {
    path: '/health-check',
    component: 'health-check',
    title: 'Health Check — UK Mesh Network',
    description: 'Send a test message on MeshCore and see which observers heard your radio.',
    sitemap: true,
  },
  {
    path: '/repeater',
    component: 'repeater',
    title: 'Repeater Search — UK Mesh Network',
    description: 'Search and browse MeshCore repeater nodes across the UK network. View coverage, uptime, and connection details.',
    sitemap: true,
  },
  {
    path: '/companion',
    component: 'companion',
    title: 'MeshCore Companion Activity — UK Mesh Network',
    description: 'Explore recent privacy-safe companion activity and learn how companion clients participate in the UK MeshCore network.',
    sitemap: true,
  },
  {
    path: '/docs',
    component: 'docs',
    title: 'Docs — UK Mesh Network',
    description: 'Radio settings, repeater placement, network etiquette, and troubleshooting guidance for UK MeshCore operators.',
    sitemap: true,
  },
  {
    path: '/open-source',
    component: 'open-source',
    title: 'Open Source — UK Mesh Network',
    description: 'Libraries and open-source technologies powering the UK Mesh analytics platform.',
    sitemap: true,
  },
  {
    path: '/spam',
    component: 'spam',
    title: 'Spam Watch — UK Mesh Network',
    description: 'Privacy-safe detection of suspected repeated-message clusters on the UK MeshCore network.',
    sitemap: true,
  },
  {
    path: '/topology',
    component: 'topology',
    title: 'Repeater Topology — UK Mesh Network',
    description: 'Explore recent viable repeater relationships, highly connected relay hubs, and observed MeshCore network topology across the UK.',
    sitemap: true,
  },
  {
    path: '/privacy',
    component: 'privacy',
    title: 'Privacy — UK Mesh Network',
    description: 'What data UK Mesh Analytics collects, why, how long it is kept, and how to exercise your rights.',
    sitemap: true,
  },
  {
    path: '/login',
    component: 'owner',
    title: 'Repeater Owner Portal — UK Mesh Network',
    description: 'Log in to manage your MeshCore repeater node on the UK Mesh network.',
    sitemap: false,
  },
  {
    path: '/regions',
    component: 'regions',
    title: 'Regions — UK Mesh Network',
    description: 'MeshCore region scoping on the UK mesh: which regions carry scoped flood traffic, the repeaters relaying it, and their observed regional footprints.',
    sitemap: true,
  },
  {
    path: '/tropo',
    component: 'tropo',
    title: 'Tropospheric Ducting Forecast — UK Mesh Network',
    description: 'Five-day NOAA GFS forecast of tropospheric ducting potential over the UK, with a 3-hourly map, ducting index, and strongest-window guidance.',
    sitemap: true,
  },
  { path: '/about', redirectTo: '/', sitemap: false },
  { path: '/explore', redirectTo: '/', sitemap: false },
  { path: '/mqtt', redirectTo: '/install', sitemap: false },
] as const;

export const PUBLIC_CONTENT_ROUTES = PUBLIC_ROUTES.filter(
  (route): route is PublicRouteDefinition & {
    component: PublicRouteComponent;
    title: string;
    description: string;
  } => Boolean(route.component && route.title && route.description),
);
