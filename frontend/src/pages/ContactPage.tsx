import { SitePageHeader } from './shared/SitePageHeader.js';
import { observerRegistrationLink } from '../config/site.js';
import './docs-pages.css';
import React from 'react';
import { Link } from 'react-router';

export const ContactPage: React.FC = () => (
  <div className="site-content site-prose">
    <SitePageHeader title="Contact" subtitle="UK Mesh" />
    <section className="prose-section">
      <p>
        Get in touch about the website, the UK mesh network or an observer account.
      </p>
    </section>
    <div className="contact-page__options">
      <section className="prose-section">
        <h2>Discord and email</h2>
        <ul>
          <li>
            <strong>Discord</strong> <code>sudogadget</code>
          </li>
          <li>
            <strong>Email</strong> <a href="mailto:ukmesh@proton.me">ukmesh@proton.me</a>
          </li>
        </ul>
      </section>
      <section className="prose-section">
        <h2>Adding an observer</h2>
        <p>
          Use the <Link to={observerRegistrationLink()}>observer registration form</Link> to set up an account or request help with older firmware.
        </p>
      </section>
    </div>
  </div>
);
