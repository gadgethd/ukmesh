import {SitePageHeader} from './shared/SitePageHeader.js';
import {Link} from 'react-router';
import './reference.css';
export const NotFoundPage=()=> <div className="ref-page">
  <SitePageHeader title="Page not found" subtitle="404"/>
  <h2>We couldn’t find that page</h2>
  <p>Check the address or choose a destination below.</p>
  <div className="ref-recovery">
    <Link to="/">Network overview →</Link>
    <Link to="/repeater">Find a repeater →</Link>
    <Link to="/install">Set up a radio →</Link>
    <Link to="/contact">Contact UK Mesh →</Link>
  </div>
</div>;
