import { getCurrentSite } from '../../config/site.js';
import { ToolFrame } from './ToolFrame.js';

export default function LiveMapPage() {
  const site = getCurrentSite();
  return site.embeddedTools ? <ToolFrame title="CoreScope Live Map" heading="Live map" provider="CoreScope"
    src={site.embeddedTools.mapUrl} fullViewUrl={site.embeddedTools.fullMapUrl} /> : <section className="site-section site-content">
    <h1>Live Map</h1>
    <a className="site-btn site-btn--primary" href={site.appUrl}>Open Live Map</a>
  </section>;
}
