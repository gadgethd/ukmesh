import { useEffect,useRef,type SyntheticEvent } from 'react';
import {attachGlass} from '../shared/liquidGlass.js';
import healthPreview from './health-preview.css?inline';
import { RadioWorkspace } from './RadioWorkspace.js';
import { useSearchParams } from 'react-router';
import { validRegionName } from '../../utils/regionUrlState.js';
import { ToolFrame } from './ToolFrame.js';

const toolPath = '/tools/health-check';
const uuid = /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i;

// Apply the preview only to the loaded same-origin Health Check. Do not
// change its stored theme or touch other tools sharing the DEV origin.
function themeCheck(event: SyntheticEvent<HTMLDivElement>) {
  if (!(event.target instanceof HTMLIFrameElement)) return;
  const doc = event.target.contentDocument;
  if (!doc?.body || doc.location.origin !== location.origin || !doc.location.pathname.startsWith(toolPath + '/')) return;
  doc.documentElement.setAttribute('data-health-glass', '');
  doc.documentElement.style.colorScheme = 'dark';
  doc.body.dataset.uiTheme = 'dark';
  const style = doc.createElement('style');
  style.textContent = healthPreview;
  doc.head.append(style);
  return doc;
}

export default function HealthCheckPage() {
  const teardown=useRef<(()=>void)|undefined>(undefined);
  useEffect(()=>()=>teardown.current?.(),[]);
  const [params] = useSearchParams();
  const check = params.get('check');
  const selection = new URLSearchParams();
  const node = params.get('node');
  if (node && params.getAll('node').length === 1 && /^[a-f\d]{64}$/i.test(node)) selection.set('node', node);
  const region = params.get('region');
  if (region && params.getAll('region').length === 1 && validRegionName(region)) selection.set('region', region);
  const src = check && uuid.test(check) ? `${toolPath}/share/${check}`
    : `${toolPath}/app${selection.size ? '?' + selection : ''}`;
  return (
    <div className="mesh-check" onLoadCapture={event=>{
      const doc=themeCheck(event);
      if(!doc)return;
      teardown.current?.();
      // The iframe's viewport excludes the sidebar. Size its gutters against
      // the same window as the other pages, even as the sidebar collapses.
      const detach = attachGlass(doc);
      const syncSize = () => {
        doc.documentElement.style.setProperty('--window-width', window.innerWidth + 'px');
        doc.documentElement.style.setProperty('--window-height', window.innerHeight + 'px');
      };
      syncSize();
      window.addEventListener('resize', syncSize);
      teardown.current = () => {
        window.removeEventListener('resize', syncSize);
        detach?.();
      };
    }}>
      <RadioWorkspace tool="health">
        <ToolFrame title="UK Mesh Health Check" heading="Health Check" src={src} fullViewUrl={false} />
      </RadioWorkspace>
    </div>
  );
}
