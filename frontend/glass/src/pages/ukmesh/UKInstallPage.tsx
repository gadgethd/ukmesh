import { Link, Navigate, useLocation } from 'react-router';
import { hasMcrsFlasher } from '../../config/site.js';
import { SitePageHeader } from '../shared/SitePageHeader.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import '../radio-journey.css';

const settings = [
  ['Profile', 'EU/UK Narrow'], ['Frequency', '869.618 MHz'], ['Bandwidth', '62.5 kHz'],
  ['Spreading factor', 'SF8'], ['Coding rate', 'CR8'], ['Channel', 'Public'],
];

export function UKInstallPage() {
  const { hash } = useLocation();
  if (hasMcrsFlasher() && ['#mqtt-registration', '#mqtt-observer'].includes(hash)) {
    return <Navigate replace to="/flash?mode=manual" />;
  }
  return <div className="companion-setup">
    <SitePageHeader title="Setup" subtitle="Radio setup"/>
    <header>
      <h2>Get your companion on the mesh</h2>
      <p>Start with a MeshCore companion radio, its antenna and the MeshCore app on your phone.</p>
    </header>
    <div className="companion-flow">
      <ol className="companion-task">
        <li>
          <h3>Pair your phone</h3>
          <p>Attach the antenna and turn on your companion. Enable Bluetooth on your phone. In MeshCore, tap <strong>Add device</strong> and select your radio from the scan.</p>
        </li>
        <li>
          <h3>Set your radio profile</h3>
          <p>Give your node a name other people will recognise. Set the role to <strong>Client</strong>, choose <strong>EU/UK Narrow</strong> and save the settings.</p>
        </li>
        <li>
          <h3>Send a test message</h3>
          <p>Open <strong>Public</strong> and send a short hello. Everyone on this channel can read it. Look for <strong>Heard X Repeats</strong> to confirm your radio heard a relay.</p>
          <p>Still seeing “Sent”? Check the radio settings, try a higher position and run a health check to see which observers heard you.</p>
          <Link className="site-btn site-btn--primary" to="/health-check"><NavigationIcon name="health"/>Open Health Check</Link>
        </li>
      </ol>
      <aside className="companion-task">
        <h3>UK radio settings</h3>
        <dl className="companion-specs">
          {settings.map(([key,value]) => <div key={key}><dt>{key}</dt><dd>{value}</dd></div>)}
        </dl>
        <Link to="/docs#topic-1">Radio settings guide</Link>
        <Link to="/docs#topic-4">Troubleshoot your connection</Link>
      </aside>
    </div>
  </div>;
}
