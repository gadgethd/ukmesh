import React from 'react';
import { useLocation } from 'react-router';
import { getCurrentSite, hasMcrsFlasher, hopReachEnabled } from '../config/site.js';
import { SEO_META, SITE_SEO_DEFAULTS } from '../config/seo.js';
import { useDocumentMeta } from '../hooks/useDocumentMeta.js';

export const SeoHead: React.FC = () => {
  const { pathname } = useLocation();
  const path = pathname.replace(/\/+$/, '') || '/';
  const site = getCurrentSite();
  const siteMeta = SEO_META[site.id]?.[path];
  const publicMeta = SEO_META.ukmesh?.[path];
  const siteDefaults = SITE_SEO_DEFAULTS[site.id];

  let meta = siteMeta;
  if (publicMeta && site.id === 'dev') {
    meta = { ...publicMeta, title: publicMeta.title.replace('UK Mesh Network', site.footerName) };
  }
  if (path === '/flash' && hasMcrsFlasher()) {
    meta = { title: `Become an observer — ${site.footerName}`, description: 'Set up a new MCRS repeater over USB or register an existing observer.' };
  }
  if (path === '/hopreach' && hopReachEnabled) {
    meta = { title: `HopReach — ${site.footerName}`, description: 'Plan repeaters and check MeshCore radio coverage.' };
  }
  const canonicalUrl = siteDefaults && siteMeta
    ? `${siteDefaults.baseUrl}${path === '/' ? '' : path}`
    : undefined;

  useDocumentMeta({
    title: meta?.title ?? `Page not found — ${site.footerName}`,
    description: meta?.description ?? 'The requested UK Mesh page could not be found.',
    canonicalUrl,
  });

  return null;
};
