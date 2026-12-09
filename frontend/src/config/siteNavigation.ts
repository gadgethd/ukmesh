import { getCurrentSite, hasMcrsFlasher } from './site.js';

export type SiteIcon = 'home' | 'menu' | 'map' | 'chat' | 'packets' | 'radio' | 'search' | 'owner';
export type SiteDestination = {
  to: string;
  label: string;
  description: string;
  aliases?: string;
  icon?: SiteIcon;
  external?: boolean;
};
export type SiteNavigationGroup = { label: string; links: readonly SiteDestination[] };

export function getSiteNavigation(): SiteNavigationGroup[] {
  const site = getCurrentSite();
  const tools = site.embeddedTools;
  const flasher = hasMcrsFlasher();
  const chat: SiteDestination = {
    to: '/feed', label: tools ? 'Chats' : 'Feed', description: 'Read messages from public MeshCore channels.',
    aliases: 'beacon live traffic messages', icon: 'chat',
  };
  return [
    { label: 'Overview', links: [
      { to: '/', label: 'Home', description: 'See network activity and coverage at a glance.', icon: 'home' },
    ] },
    { label: 'Live', links: [
      { to: tools ? '/live-map' : site.appUrl, label: 'Live map', description: 'View MeshCore nodes and packet paths.',
        aliases: 'corescope coverage', icon: 'map', external: !tools },
      chat,
      { to: '/feed/packets', label: 'Packets', description: 'Inspect the raw radio packet feed.',
        aliases: 'beacon raw packets traffic', icon: 'packets' },
      ...(tools ? [
        { to: tools.fullMapUrl, label: 'CoreScope', description: 'Open the standalone CoreScope map.', external: true },
        { to: tools.feedUrl, label: 'Beacon', description: 'Open Beacon’s public channels directly.', external: true },
      ] : []),
    ] },
    { label: 'Network', links: [
      { to: '/repeater', label: 'Repeaters', description: 'Find a repeater by name, observer code or key.', aliases: 'nearby node search' },
      { to: '/regions', label: 'Regions', description: 'See where regional traffic was relayed.', aliases: 'coverage' },
      { to: '/topology', label: 'Topology', description: 'Explore the links between repeaters.', aliases: 'graph coverage' },
    ] },
    { label: 'Radio setup', links: [
      { to: '/install', label: 'Setup', description: 'Get a companion radio on air or connect an observer.', aliases: 'install hardware mqtt', icon: 'radio' },
      ...(flasher ? [
        { to: '/flash', label: 'Flash a repeater', description: 'Install MCRS and register or link your repeater.', aliases: 'usb mcrs firmware' },
        { to: '/flash?mode=manual', label: 'Register an existing observer', description: 'Create MQTT credentials for an existing repeater.', aliases: 'enrol signup' },
        { to: '/flash?mode=link', label: 'Link a repeater', description: 'Connect an existing repeater to your owner account over USB.', aliases: 'claim pair public key' },
      ] : [
        { to: '/install#mqtt-registration', label: 'Register an observer', description: 'Set up MQTT enrollment for your repeater.', aliases: 'enrol signup' },
      ]),
      { to: '/health-check', label: 'Health Check', description: 'Send a test message and see which observers heard it.', aliases: 'diagnose check connection' },
      { to: '/docs', label: 'Radio guides', description: 'Look up settings, placement and troubleshooting.' },
    ] },
    { label: 'Analysis', links: [
      { to: '/stats', label: 'Statistics', description: 'Review traffic, paths and signal strength.', aliases: 'charts telemetry analytics' },
      { to: '/tropo', label: 'Tropo forecast', description: 'Check the five-day forecast for tropospheric ducting.', aliases: 'propagation weather' },
      { to: '/companion', label: 'Companion activity', description: 'See activity from handheld and room devices.' },
      { to: '/spam', label: 'Spam Watch', description: 'Review suspected repeated-message incidents.' },
    ] },
    { label: 'UK Mesh', links: [
      { to: '/login', label: 'Owner portal', description: 'Sign in to manage an observer or repeater.', aliases: 'dashboard login account' },
      { to: 'https://meshcore.gg/', label: 'Discord', description: 'Join the MeshCore community.', external: true },
      { to: '/contact', label: 'Contact', description: 'Get in touch with the UK Mesh operator.' },
      { to: '/open-source', label: 'Open source', description: 'See the projects and libraries behind UK Mesh.' },
      { to: '/privacy', label: 'Privacy', description: 'See how UK Mesh handles data.' },
    ] },
  ];
}

export function matchingSiteDestinations(groups: readonly SiteNavigationGroup[], query: string): SiteNavigationGroup[] {
  const terms = query.toLowerCase().trim().split(/\s+/).filter(Boolean);
  return groups.map(group => ({ ...group, links: group.links.filter(link => {
    const text = `${group.label} ${link.label} ${link.description} ${link.aliases ?? ''}`.toLowerCase();
    return terms.every(term => text.includes(term));
  }) })).filter(group => group.links.length > 0);
}
