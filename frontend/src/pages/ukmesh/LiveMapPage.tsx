import { useLocation } from 'react-router';
import { mountedMap } from '../../utils/mountedMap.js';
import { SitePageHeader } from '../shared/SitePageHeader.js';
import { getCurrentSite } from '../../config/site.js';
import { ToolFrame } from './ToolFrame.js';

export default function LiveMapPage() {
  const { search, hash } = useLocation();
  const site = getCurrentSite();
  return site.embeddedTools ? <ToolFrame title="CoreScope Live Map" heading="Live map" provider="CoreScope"
    src={mountedMap(site.embeddedTools.mapUrl, search, hash)} fullViewUrl={mountedMap(site.embeddedTools.fullMapUrl, search, hash)} /> : <section className="site-section site-content">
    <SitePageHeader title="Live Map" subtitle="Live" />
    <a className="site-btn site-btn--primary" href={site.appUrl}>Open Live Map</a>
  </section>;
}
