import { SitePageHeader } from './shared/SitePageHeader.js';
import React from 'react';
import { Link } from 'react-router';

export const NotFoundPage: React.FC = () => (
  <div className="site-content mesh-width">
    <section className="mesh-intro">
      <SitePageHeader title="That page is not on the mesh" subtitle="404" />
      <div><h2>Page not found</h2><p>The address may be old or mistyped. The live map, feed, and guides are still available.</p></div>
      <p><Link className="site-btn site-btn--primary" to="/">Return to the UK Mesh home page</Link></p>
    </section>
  </div>
);
