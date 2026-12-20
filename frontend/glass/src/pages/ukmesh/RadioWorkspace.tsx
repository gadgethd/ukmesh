import type { ReactNode, SyntheticEvent } from 'react';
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

export function RadioWorkspace({ children }: { children: ReactNode }) {
  return <div className="network-tool" onLoadCapture={styleRadioFrame}>{children}</div>;
}
