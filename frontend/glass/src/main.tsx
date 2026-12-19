import React, { Suspense, lazy } from 'react';
import ReactDOM from 'react-dom/client';
import { preconnect, preload, preloadModule } from 'react-dom';
import { LoadingIndicator } from './components/LoadingIndicator.js';
import { AppErrorBoundary } from './components/app/AppErrorBoundary.js';
import {
  initializeRuntimeFeatures,
  startRuntimeFeaturePolling,
} from './config/runtimeFeatures.js';
import './styles/tokens.css';
import './styles/globals.css';
import "./styles/themes.css";
import { installProductionAnalytics } from './telemetry/productionAnalytics.js';
import { installPublicWebVitals } from './telemetry/webVitals.js';

// Dedicated release targets eliminate routes belonging to the other host.
// An unset target retains the combined local/development behaviour.
const appOnly = import.meta.env.VITE_BUILD_TARGET === 'app';
const devWebsite = import.meta.env.VITE_BUILD_TARGET === 'dev-website';
const websiteOnly = import.meta.env.VITE_BUILD_TARGET === 'public-website' || devWebsite;
const App = websiteOnly ? null : lazy(() => import('./App.js').then(({ App: Component }) => ({ default: Component })));
const PublicWebsite = appOnly ? null : lazy(() => import('./components/app/PublicWebsite.js')
  .then(({ PublicWebsite: Component }) => ({ default: Component })));
const root = document.getElementById('root')!;
const hostname = window.location.hostname.toLowerCase();
const appHostname = String(import.meta.env['VITE_APP_HOSTNAME'] ?? '').trim().toLowerCase();
const buildSite = String(import.meta.env['VITE_SITE'] ?? '').trim().toLowerCase();
const buildNetwork = String(import.meta.env['VITE_NETWORK'] ?? '').trim().toLowerCase();
const isLocalhost = hostname === 'localhost' || hostname === '127.0.0.1' || hostname === '[::1]';
// Dockerfile.app supplies the ukmesh pair; the public website leaves
// VITE_NETWORK blank and the test website uses test. This keeps localhost:3003
// on the dashboard without turning either website container into the dashboard.
const isDashboardBuild = buildSite === 'ukmesh' && buildNetwork === 'ukmesh';
const isAppDomain = appOnly || (!websiteOnly && (!appHostname || hostname === appHostname || (isLocalhost && isDashboardBuild)));

// Title is managed per-route by SeoHead; only set a fallback for the app domain
if (isAppDomain) document.title = 'MeshCore Analytics';

function warmMapFiles(route: string) {
  const hint = document.head.querySelector<HTMLMetaElement>(`meta[name="glass-${route}"]`);
  // Only fetch. Vite still applies styles in import order and React.lazy
  // still owns module evaluation, suspense and error recovery.
  for (const url of hint?.content.split(' ') ?? []) {
    if (url.endsWith('.css')) preload(url, { as: 'style', crossOrigin: 'anonymous' });
    if (url.endsWith('.js')) preloadModule(url, { as: 'script', crossOrigin: 'anonymous' });
  }
}

async function bootstrap(): Promise<void> {
  // Avoid opening a third-party connection on pages that do not need tiles.
  if (/^\/(regions|topology|tropo)\/?$/.test(location.pathname)) {
    preconnect('https://tiles.openfreemap.org', { crossOrigin: 'anonymous' });
  }
  // Client error capture must be installed before any module can throw.
  if (buildSite !== 'dev' && !devWebsite) installProductionAnalytics();
  if (!isAppDomain && buildSite !== 'dev') installPublicWebVitals(window.location.pathname);
  // The map is not mounted until its same-origin kill switches have resolved.
  // initializeRuntimeFeatures handles timeout/malformed/offline failures by
  // publishing the all-disabled snapshot.
  const runtime = initializeRuntimeFeatures();
  const mapPage = devWebsite && !isAppDomain && /^\/(regions|topology)\/?$/.exec(location.pathname)?.[1];
  if (mapPage) warmMapFiles(mapPage);
  await runtime;
  // Let the selected controls start first. Fetch the shared libraries
  // while React mounts, leaving WebGL startup until after first paint.
  if (mapPage) warmMapFiles('map-core');
  startRuntimeFeaturePolling();

  ReactDOM.createRoot(root).render(
    <React.StrictMode>
      <AppErrorBoundary reportErrors={buildSite !== 'dev' && !devWebsite}>
        <Suspense fallback={<LoadingIndicator label="Loading..." variant="overlay" />}>
          {isAppDomain && App ? <App /> : PublicWebsite ? <PublicWebsite /> : null}
        </Suspense>
      </AppErrorBoundary>
    </React.StrictMode>,
  );
}

void bootstrap();
