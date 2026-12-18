import type { ReactNode, SyntheticEvent } from 'react';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import '../network-view.css';

import embeddedStyle from './embedded-radio.css?inline';

// ToolFrame remounts its iframe on reload. Capture the load on this wrapper
// so the theme only follows these two radio tools, including reloads.
function styleRadioFrame(event: SyntheticEvent<HTMLDivElement>) {
  const frame = event.target;
  if (!(frame instanceof HTMLIFrameElement)) return;
  const doc = frame.contentDocument;
  if (!doc?.head || doc.location.origin !== location.origin) return;
  const path = doc.location.pathname;
  if (path !== '/tools/hopreach/' && path !== '/tools/health-check/app'
      && !path.startsWith('/tools/health-check/share/')) return;
  if (doc.getElementById('radio-preview-theme')) return;
  const style = doc.createElement('style');
  style.id = 'radio-preview-theme';
  style.textContent = embeddedStyle;
  const palette = getComputedStyle(event.currentTarget);
  for (const token of ['bg','panel','raised','hover','border','text','muted','accent','focus','radius']) {
    const name = '--ukmesh-' + token;
    const value = palette.getPropertyValue(name);
    if (value.trim()) doc.documentElement.style.setProperty(name, value);
  }
  doc.head.append(style);
}

export function RadioWorkspace({ tool, children }: { tool:'health' | 'planning'; children:ReactNode }) {
  const health=tool==='health';
  return <div className="network-tool" onLoadCapture={styleRadioFrame}>
    {!health && <details>
      <summary>
        <NavigationIcon name="radar"/>
        <span>Plan a repeater site and estimate its coverage</span>
        <b>Quick guide</b>
      </summary>
      <ol>
        <li>Select a candidate location for the repeater.</li>
        <li>Set the antenna height and radio settings for the planned installation.</li>
        <li>Compare predicted coverage with reports from nearby repeaters. Terrain and buildings can affect reception.</li>
      </ol>
    </details>}
    {children}
  </div>;
}
