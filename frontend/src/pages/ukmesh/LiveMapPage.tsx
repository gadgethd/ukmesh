import { SitePageHeader } from '../shared/SitePageHeader.js';
import { getCurrentSite } from '../../config/site.js';
import { ToolFrame } from './ToolFrame.js';

export default function LiveMapPage() {
  const site = getCurrentSite();
  return site.embeddedTools ? <ToolFrame title="CoreScope Live Map" heading="Live map" provider="CoreScope"
    src={site.embeddedTools.mapUrl} fullViewUrl={site.embeddedTools.fullMapUrl} /> : <section className="site-section site-content">
    <SitePageHeader title="Live Map" subtitle="Live" />
    <a className="site-btn site-btn--primary" href={site.appUrl}>Open Live Map</a>
  </section>;
}
