import { Link, Navigate, useLocation } from 'react-router';
import { hasMcrsFlasher } from '../../config/site.js';
import { SitePageHeader } from '../shared/SitePageHeader.js';
import { NavigationIcon } from '../shared/SiteNavigation.js';
import '../radio-journey.css';

export function UKInstallPage() {
  const { hash } = useLocation();
  if (hasMcrsFlasher() && ['#mqtt-registration', '#mqtt-observer'].includes(hash)) {
    return <Navigate replace to="/flash?mode=manual" />;
  }
  return <div className="companion-setup">
    <SitePageHeader title="Setup" subtitle="Radio setup"/>
    <header>
      <h2>Set up your companion</h2>
      <p>You’ll need a Bluetooth companion radio, its antenna and a phone.</p>
    </header>
    <div className="companion-flow">
      <ol className="companion-task">
        <li>
          <h3>Get the MeshCore app</h3>
          <p>Attach the antenna before switching on the radio. Keep the radio near your phone and turn on Bluetooth.</p>
          <div className="companion-downloads">
            <a href="https://apps.apple.com/gb/app/meshcore/id6742354151" target="_blank" rel="noopener noreferrer">iPhone · App Store ↗</a>
            <a href="https://play.google.com/store/apps/details?id=com.liamcottle.meshcore.android" target="_blank" rel="noopener noreferrer">Android · Google Play ↗</a>
          </div>
        </li>
        <li>
          <h3>Pair your radio</h3>
          <p>Open MeshCore and allow Bluetooth or Nearby devices access. Tap <strong>Add device</strong>, start a Bluetooth scan and choose your radio from the list.</p>
          <p>If prompted, enter the six digits shown on the radio. For a radio without a screen, use the pairing code supplied with it. Wait for the app to show your connected device.</p>
        </li>
        <li>
          <h3>Match your local radio profile</h3>
          <p>Open <strong>Configure Radio</strong>. Choose a display name you’re happy to share. Check whether you want to share a location before announcing your radio.</p>
          <p>Ask your local mesh group which profile they use. Match the radio settings to theirs, then save. If the radio restarts, let the app reconnect and check your changes.</p>
          <Link to="/docs#topic-1">Which radio settings should I check? →</Link>
        </li>
        <li>
          <h3>Check you can be heard</h3>
          <p>Open the antenna menu and send one <strong>Advert</strong> to announce your radio. If you know someone nearby, ask them to check their contacts and send you a short message.</p>
          <p>A reply confirms the link in both directions. You can also check whether a UK Mesh observer heard your radio.</p>
          <Link className="site-btn site-btn--primary" to="/health-check"><NavigationIcon name="health"/>Open Health Check</Link>
        </li>
      </ol>
      <aside className="companion-task">
        <h3>Connection help</h3>
        <dl className="companion-help">
          <div><dt>Radio missing from the scan?</dt>
            <dd>Close MeshCore on any other phone connected to the radio. Check the app’s Bluetooth permission and scan again with the radio next to your phone.</dd></div>
          <div><dt>Pairing code rejected?</dt>
            <dd>Check the latest code on the radio. If you’ve paired it before, forget the old pairing in your phone’s Bluetooth settings and reconnect from MeshCore.</dd></div>
          <div><dt>Connected but no replies?</dt>
            <dd>“Sent” means your phone passed the message to the radio. A repeat means your radio heard a relay. Try a higher spot by a window, then check your profile with your local group.</dd></div>
        </dl>
        <Link to="/docs#topic-4">Troubleshooting guide →</Link>
      </aside>
    </div>
  </div>;
}
