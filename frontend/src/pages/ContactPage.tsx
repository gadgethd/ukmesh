import { SitePageHeader } from './shared/SitePageHeader.js';
import { observerRegistrationLink } from '../config/site.js';
import './docs-pages.css';
import React from 'react';
import { Link } from 'react-router';

export const ContactPage: React.FC = () => (
  <div className="site-content site-prose mesh-width contact-page">
    <SitePageHeader title="Contact" subtitle="UK Mesh" />
    <header className="mesh-intro">
      <div>
        <h2>Get in touch</h2>
        <p>Ask about the network, report a website problem or get help with your observer account.</p>
      </div>
    </header>
    <div className="contact-page__options">
      <section className="prose-section">
        <h2>Discord and email</h2>
        <dl>
          <div><dt>Discord</dt><dd><code>sudogadget</code></dd></div>
          <div><dt>Email</dt><dd><a href="mailto:ukmesh@proton.me">ukmesh@proton.me</a></dd></div>
        </dl>
      </section>
      <section className="prose-section">
        <h2>Adding an observer</h2>
        <p>Set up an account or request help with older firmware.</p>
        <Link className="site-btn site-btn--primary" to={observerRegistrationLink()}>Register an observer</Link>
      </section>
      <section className="prose-section">
        <h2>Automated access</h2>
        <p>Automated collection, scraping and bulk downloads of UKMesh data are not permitted without written permission. If you have a specific use in mind, email <a href="mailto:ukmesh@proton.me">ukmesh@proton.me</a>.</p>
      </section>
    </div>
  </div>
);
