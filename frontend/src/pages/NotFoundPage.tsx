import { SitePageHeader } from './shared/SitePageHeader.js';
import React from 'react';
import { Link } from 'react-router';

export const NotFoundPage: React.FC = () => (
  <div className="site-content site-prose">
    <section className="docs-page">
      <SitePageHeader title="That page is not on the mesh" subtitle="404" />
      <p>The address may be old or mistyped. The live map, feed, and guides are still available.</p>
      <p><Link to="/">Return to the UK Mesh home page</Link></p>
    </section>
  </div>
);
